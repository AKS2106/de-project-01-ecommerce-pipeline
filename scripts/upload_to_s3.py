"""
Ingestion script: upload raw local files to S3 raw zone.
In production this would be triggered by Lambda or an Airflow DAG.
"""
import boto3, os, sys
from datetime import datetime

BUCKET_NAME = "ecom-p1-pipeline"  # ← CHANGE THIS
AWS_REGION  = "ap-south-2"

s3 = boto3.client("s3", region_name=AWS_REGION)

def create_bucket():
    try:
        s3.head_bucket(Bucket=BUCKET_NAME)
        print(f"Bucket {BUCKET_NAME} exists")
    except:
        s3.create_bucket(Bucket=BUCKET_NAME)
        s3.put_bucket_versioning(
            Bucket=BUCKET_NAME,
            VersioningConfiguration={"Status": "Enabled"}
        )
        print(f"Created bucket {BUCKET_NAME} with versioning ✓")

def upload_file(local_path, s3_key):
    s3.upload_file(
        Filename=local_path, Bucket=BUCKET_NAME, Key=s3_key,
        ExtraArgs={"Metadata": {
            "upload_timestamp": datetime.utcnow().isoformat(),
            "pipeline_version": "1.0",
        }}
    )
    print(f"  ✓ {local_path} → s3://{BUCKET_NAME}/{s3_key}")

def main():
    create_bucket()
    uploads = [
        ("data/raw/orders/orders_2024.csv",
         "raw/orders/year=2024/month=01/day=01/orders_2024.csv"),
        ("data/raw/returns/returns_2024.json",
         "raw/returns/year=2024/month=01/day=01/returns_2024.json"),
        ("data/raw/events/events_2024.json",
         "raw/events/year=2024/month=01/day=01/events_2024.json"),
    ]
    print(f"\nUploading {len(uploads)} files...")
    for local_path, s3_key in uploads:
        if os.path.exists(local_path):
            upload_file(local_path, s3_key)
        else:
            print(f"  ✗ Not found: {local_path}"); sys.exit(1)
    print("\n✅ Upload complete!")

if __name__ == "__main__":
    main()