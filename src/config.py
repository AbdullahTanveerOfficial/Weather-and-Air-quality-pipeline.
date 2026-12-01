"""Shared settings and data-lake helpers."""
import os

import boto3
from botocore.exceptions import ClientError

BUCKET = "lake"
CITIES = {
    "islamabad": (33.6844, 73.0479),
    "lahore": (31.5204, 74.3587),
    "karachi": (24.8607, 67.0011),
    "peshawar": (34.0151, 71.5249),
    "quetta": (30.1798, 66.9750),
    "jhang": (31.2781, 72.3317),
}
WEATHER_FIELDS = ["temperature_2m", "relative_humidity_2m", "precipitation", "wind_speed_10m"]
AIR_FIELDS = ["pm2_5", "pm10", "us_aqi"]


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("S3_ENDPOINT", "http://localhost:8333"),
        aws_access_key_id=os.getenv("S3_ACCESS_KEY", "local"),
        aws_secret_access_key=os.getenv("S3_SECRET_KEY", "local"),
        region_name="us-east-1",
    )


def ensure_bucket(s3):
    try:
        s3.head_bucket(Bucket=BUCKET)
    except ClientError as error:
        if error.response["Error"]["Code"] not in ("404", "NoSuchBucket"):
            raise
        s3.create_bucket(Bucket=BUCKET)
