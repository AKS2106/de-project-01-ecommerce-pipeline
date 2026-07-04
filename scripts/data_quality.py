"""
Standalone data quality checks. Run after ETL to validate output.
Generates: data/quality_report.json
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import json
from datetime import datetime

spark = SparkSession.builder.master("local[*]").appName("dq").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

def check_completeness(df, columns):
    """Check null % for each column. Fails if > 5% nulls."""
    total = df.count()
    results = {}
    for col in columns:
        nulls = df.filter(F.col(col).isNull()).count()
        results[col] = {
            "null_count": nulls,
            "null_pct":   round(nulls / total * 100, 2),
            "passed":     nulls / total < 0.05,
        }
    return results

def check_uniqueness(df, columns):
    """Check for duplicates in key columns."""
    total = df.count()
    results = {}
    for col in columns:
        distinct = df.select(col).distinct().count()
        results[col] = {
            "dupes":  total - distinct,
            "passed": (total - distinct) == 0,
        }
    return results

def check_referential_integrity(child_df, parent_df, child_key, parent_key):
    """Check all FK values exist in parent table (no orphans)."""
    orphans = (child_df.select(child_key)
        .join(parent_df.select(parent_key),
              child_df[child_key] == parent_df[parent_key], "left_anti")
        .count())
    return {"orphan_rows": orphans, "passed": orphans == 0}

if __name__ == "__main__":
    fact  = spark.read.parquet("data/processed/fact_orders")
    dim_c = spark.read.parquet("data/processed/dim_customer") if __import__('os').path.exists("data/processed/dim_customer") else None

    checks = {
        "completeness": check_completeness(fact, ["order_key", "customer_key", "net_revenue"]),
        "uniqueness":   check_uniqueness(fact, ["order_id"]),
    }

    report = {
        "run_at":        datetime.utcnow().isoformat(),
        "checks":        checks,
        "overall_passed": all(
            v.get("passed", True)
            for section in checks.values()
            for v in section.values()
        )
    }
    with open("data/quality_report.json", "w") as f:
        json.dump(report, f, indent=2)

    status = "✅ PASSED" if report["overall_passed"] else "❌ FAILED"
    print(f"Data Quality: {status}")
    print("Report saved to data/quality_report.json")