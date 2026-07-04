"""
PySpark ETL Job — E-commerce Order Analytics
Runs locally with: python3 scripts/glue_etl_job.py --env local
Deploy to AWS Glue with: --env glue --bucket your-bucket-name
"""
import sys, argparse, logging
from datetime import datetime
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

parser = argparse.ArgumentParser()
parser.add_argument("--env",    default="local")
parser.add_argument("--bucket", default="ecom-pipeline-yourname-2024")
args, _ = parser.parse_known_args()

RAW_BASE = "data/raw"       if args.env == "local" else f"s3://{args.bucket}/raw"
OUT_BASE = "data/processed"  if args.env == "local" else f"s3://{args.bucket}/processed"

spark = (
    SparkSession.builder.appName("ecom-etl")
    .master("local[*]")  # uses all CPU cores locally
    .config("spark.sql.adaptive.enabled", "true")      # AQE: auto-optimizes joins
    .config("spark.sql.shuffle.partitions", "8")       # low for local dev (default is 200)
    .config("spark.sql.parquet.compression.codec", "snappy")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# ── INGEST ──────────────────────────────────────────────
def ingest_orders() -> DataFrame:
    log.info("Ingesting orders...")
    df = spark.read.option("header", "true").option("inferSchema", "true").csv(f"{RAW_BASE}/orders/")
    log.info(f"  → {df.count()} raw orders")
    return df

def ingest_returns() -> DataFrame:
    log.info("Ingesting returns...")
    return spark.read.option("multiline", "true").json(f"{RAW_BASE}/returns/")

def ingest_events() -> DataFrame:
    log.info("Ingesting events...")
    return spark.read.option("multiline", "true").json(f"{RAW_BASE}/events/")

# ── DATA QUALITY ────────────────────────────────────────
def run_quality_checks(df, table_name, checks):
    """Validates rules, marks bad rows as invalid, logs results."""
    total = df.count()
    df    = df.withColumn("_is_valid", F.lit(True))
    df    = df.withColumn("_failed_checks", F.lit(""))

    for name, condition in checks.items():
        failed = df.filter(~condition).count()
        log.info(f"  {name}: {failed}/{total} failed ({round(failed/total*100,1)}%)")
        df = df.withColumn("_is_valid",
            F.when(~condition, F.lit(False)).otherwise(F.col("_is_valid")))
        df = df.withColumn("_failed_checks",
            F.when(~condition, F.concat(F.col("_failed_checks"), F.lit(f"|{name}")))
            .otherwise(F.col("_failed_checks")))

    valid   = df.filter(F.col("_is_valid")).count()
    log.info(f"  → {valid} valid, {total-valid} quarantined")
    return df

# ── DIM DATE ────────────────────────────────────────────
def build_dim_date():
    # Generate a row for every day in 2024 using Spark's sequence function
    dates_df = spark.sql("""
        SELECT explode(sequence(to_date('2024-01-01'), to_date('2024-12-31'),
                                interval 1 day)) AS full_date
    """)
    return dates_df.select(
        F.date_format("full_date", "yyyyMMdd").cast(IntegerType()).alias("date_key"),
        F.col("full_date"),
        F.year("full_date").alias("year"),
        F.quarter("full_date").alias("quarter"),
        F.month("full_date").alias("month"),
        F.date_format("full_date", "MMMM").alias("month_name"),
        F.dayofweek("full_date").alias("day_of_week"),
        F.date_format("full_date", "EEEE").alias("day_name"),
        F.when(F.dayofweek("full_date").isin([1, 7]), True).otherwise(False).alias("is_weekend"),
        F.lit(False).alias("is_holiday"),
    )

# ── FACT ORDERS ─────────────────────────────────────────
def build_fact_orders(orders_df, returns_df):
    clean = orders_df.filter(F.col("_is_valid")).drop("_is_valid", "_failed_checks")
    clean = (clean
        .withColumn("order_date_ts",  F.to_timestamp("order_date", "yyyy-MM-dd HH:mm:ss"))
        .withColumn("order_date_key", F.date_format("order_date_ts", "yyyyMMdd").cast(IntegerType()))
        .withColumn("order_amount",   F.col("order_amount").cast(DoubleType()))
        .withColumn("quantity",       F.col("quantity").cast(IntegerType()))
        .withColumn("gross_revenue",  F.round(F.col("quantity") * F.col("unit_price"), 2))
        .withColumn("net_revenue",    F.col("order_amount"))
        .withColumn("discount_amount", F.round(F.col("gross_revenue") - F.col("net_revenue"), 2))
        .withColumn("customer_key",   F.md5(F.col("customer_id")))
        .withColumn("product_key",    F.md5(F.col("product_id")))
        .withColumn("order_key",      F.md5(F.col("order_id")))
    )
    ret_clean = (returns_df.filter(F.col("_is_valid"))
        .select(F.col("order_id").alias("ret_order_id"), "refund_amount"))

    fact = (clean.join(ret_clean, clean.order_id == ret_clean.ret_order_id, "left")
        .withColumn("is_returned",  F.col("ret_order_id").isNotNull())
        .withColumn("refund_amount", F.coalesce(F.col("refund_amount"), F.lit(0.0)))
        .withColumn("year",  F.year("order_date_ts"))
        .withColumn("month", F.month("order_date_ts"))
        .withColumn("etl_inserted_at", F.current_timestamp())
    )
    log.info(f"  → {fact.count()} fact rows")
    return fact

# ── WRITE ───────────────────────────────────────────────
def write_table(df, name, partition_cols=None):
    path   = f"{OUT_BASE}/{name}"
    writer = df.coalesce(1).write.mode("overwrite").format("parquet")
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.save(path)
    log.info(f"  ✓ Written: {path}")

# ── MAIN ────────────────────────────────────────────────
def main():
    log.info("ETL Job started")
    orders_raw  = ingest_orders()
    returns_raw = ingest_returns()

    orders_qc = run_quality_checks(orders_raw, "orders", {
        "order_id_not_null":     F.col("order_id").isNotNull(),
        "customer_id_not_null":  F.col("customer_id").isNotNull(),
        "amount_positive":       F.col("order_amount").cast(DoubleType()) > 0,
        "quantity_positive":     F.col("quantity").cast(IntegerType()) > 0,
    })
    returns_qc = run_quality_checks(returns_raw, "returns", {
        "return_id_not_null":  F.col("return_id").isNotNull(),
        "refund_positive":     F.col("refund_amount").cast(DoubleType()) >= 0,
    })

    dim_date    = build_dim_date()
    fact_orders = build_fact_orders(orders_qc, returns_qc)

    write_table(dim_date,    "dim_date")
    write_table(fact_orders, "fact_orders", ["year", "month"])
    log.info("✅ ETL Job complete")

if __name__ == "__main__":
    main()