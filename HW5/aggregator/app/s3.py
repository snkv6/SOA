import logging
import os

import boto3

from app import postgres

BUCKET = "movie-analytics"

logger = logging.getLogger("s3")

s3 = boto3.client(
    "s3",
    endpoint_url=os.environ.get("S3_ENDPOINT", "http://localhost:9000"),
    aws_access_key_id=os.environ.get("S3_ACCESS_KEY", "minio"),
    aws_secret_access_key=os.environ.get("S3_SECRET_KEY", "minio12345"),
    region_name="us-east-1",
)


def export(day):
    rows = postgres.load(day)
    if not rows:
        raise RuntimeError(f"no metrics for {day}")

    lines = ["metric_date,metric_name,dimension,value,computed_at"]
    for metric_date, name, dimension, value, computed_at in rows:
        lines.append(f"{metric_date},{name},{dimension},{value},{computed_at.isoformat()}")

    key = f"daily/{day}/aggregates.csv"
    s3.put_object(Bucket=BUCKET, Key=key, Body="\n".join(lines).encode())
    logger.info("exported %s rows to s3://%s/%s", len(rows), BUCKET, key)
    return f"s3://{BUCKET}/{key}"
