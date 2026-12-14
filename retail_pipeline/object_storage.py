
import os
from pathlib import Path

import boto3
from botocore.config import Config


REPORT_FILES = [
    "daily_sales.csv",
    "city_sales.csv",
    "category_sales.csv",
    "product_sales.csv",
    "data_quality.csv"
]


def get_s3_client():

    return boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT_URL"],
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name=os.getenv("S3_REGION", "us-east-1"),
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            connect_timeout=10,
            read_timeout=30,
            retries={
                "max_attempts": 3,
                "mode": "standard"
            },
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required"
        )
    )


def upload_reports():

    s3 = get_s3_client()

    bucket = os.environ["S3_BUCKET"]

    report_dir = Path(
        os.getenv("REPORT_DIR", "/opt/airflow/reports")
    )

    print("=" * 60)
    print("RetailStream - Object Storage Upload")
    print("=" * 60)

    # Verify bucket access
    s3.head_bucket(Bucket=bucket)

    print(f"Connected to bucket: {bucket}")

    # Check that every required report exists
    for filename in REPORT_FILES:

        file_path = report_dir / filename

        if not file_path.is_file():
            raise FileNotFoundError(
                f"Required report not found: {file_path}"
            )

    uploaded_files = []

    # Upload reports
    for filename in REPORT_FILES:

        file_path = report_dir / filename

        object_key = f"reports/{filename}"

        s3.upload_file(
            str(file_path),
            bucket,
            object_key,
            ExtraArgs={
                "ContentType": "text/csv"
            }
        )

        metadata = s3.head_object(
            Bucket=bucket,
            Key=object_key
        )

        print(
            f"Uploaded: {object_key} "
            f"({metadata['ContentLength']} bytes)"
        )

        uploaded_files.append(object_key)

    print("-" * 60)
    print(f"Total files uploaded: {len(uploaded_files)}")
    print("Object storage upload completed successfully.")
    print("=" * 60)

    return uploaded_files


def list_reports():

    s3 = get_s3_client()

    bucket = os.environ["S3_BUCKET"]

    paginator = s3.get_paginator("list_objects_v2")

    print("\nFiles available in object storage:")
    print("-" * 60)

    for page in paginator.paginate(
        Bucket=bucket,
        Prefix="reports/"
    ):

        for item in page.get("Contents", []):

            print(
                f"{item['Key']} | "
                f"{item['Size']} bytes"
            )


if __name__ == "__main__":

    upload_reports()

    list_reports()
