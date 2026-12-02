import boto3
import pandas as pd

from botocore import UNSIGNED
from botocore.config import Config


BUCKET_NAME = "ons-aws-prod-opendata"


def get_s3_client():
    """Create an anonymous client for the public ONS S3 bucket."""
    return boto3.client(
        "s3",
        config=Config(
            signature_version=UNSIGNED,
            retries={"max_attempts": 5, "mode": "standard"},
        ),
    )


def file_url(key: str) -> str:
    return f"https://{BUCKET_NAME}.s3.amazonaws.com/{key}"


def list_files(prefix: str, extension: str = ".parquet") -> pd.DataFrame:
    """
    List files available under an ONS S3 prefix.

    Paginates through every result page (a single list_objects_v2 call
    returns at most 1000 keys) and returns metadata for each matching file,
    sorted by key.
    """

    s3 = get_s3_client()

    paginator = s3.get_paginator("list_objects_v2")

    page_iterator = paginator.paginate(
        Bucket=BUCKET_NAME,
        Prefix=prefix,
    )

    records = []

    for page in page_iterator:
        for obj in page.get("Contents", []):

            key = obj["Key"]

            if not key.endswith(extension):
                continue

            records.append(
                {
                    "s3_key": key,
                    "file_name": key.split("/")[-1],
                    "size": obj["Size"],
                    "etag": obj["ETag"].strip('"'),
                    "last_modified": obj["LastModified"],
                    "url": file_url(key),
                }
            )

    columns = ["s3_key", "file_name", "size", "etag", "last_modified", "url"]
    df = pd.DataFrame(records, columns=columns)
    return df.sort_values("s3_key", ignore_index=True)
