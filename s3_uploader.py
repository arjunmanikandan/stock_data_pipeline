import logging
import os
import sys
from pathlib import Path

import boto3
from botocore.exceptions import ClientError, NoCredentialsError
from dotenv import load_dotenv


# -----------------------------------------------------------------------------
# Configuration
# -----------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / "config.env")


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(funcName)s | %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
    force=True,
)

logger = logging.getLogger(__name__)


# -----------------------------------------------------------------------------
# Utility Functions
# -----------------------------------------------------------------------------

def resolve_file_path(path: str) -> Path:
    """
    Resolve relative paths against the project directory.
    """
    file_path = Path(path)

    if not file_path.is_absolute():
        file_path = BASE_DIR / file_path

    return file_path.resolve()


def validate_environment_variables():
    """
    Validate mandatory environment variables.
    """

    required = [
        "AWS_REGION",
        "RAW_STOCK_DATA_DIR_PATH",
        "S3_BUCKET_URL",
    ]

    logger.info("Validating environment variables.")

    missing = [item for item in required if not os.getenv(item)]

    if missing:
        raise EnvironmentError(
            f"Missing required environment variables: {', '.join(missing)}"
        )

    logger.info("Environment validation successful.")


# -----------------------------------------------------------------------------
# Extract Files
# -----------------------------------------------------------------------------

def extract_raw_stock_data_batch_file_paths():

    logger.info("Scanning local directory for NDJSON files.")

    folder = resolve_file_path(os.getenv("RAW_STOCK_DATA_DIR_PATH"))

    if not folder.exists():
        raise FileNotFoundError(f"Directory does not exist: {folder}")

    files = sorted(folder.glob("*.ndjson"))

    logger.info("Discovered %d NDJSON files.", len(files))

    for file in files:
        logger.debug("Discovered file: %s", file.name)

    return files


# -----------------------------------------------------------------------------
# AWS
# -----------------------------------------------------------------------------

def get_s3_client():

    logger.info("Initializing AWS Session.")

    try:

        session = boto3.Session()

        credentials = session.get_credentials()

        if credentials is None:
            raise NoCredentialsError()

        logger.info("AWS credentials detected successfully.")

        s3 = session.client(
            "s3",
            region_name=os.getenv("AWS_REGION"),
        )

        logger.info("Successfully created S3 client.")

        return s3

    except NoCredentialsError:

        logger.exception(
            "AWS credentials not found. Run 'aws configure' first."
        )
        raise

    except Exception:

        logger.exception("Failed to initialize S3 client.")
        raise


# -----------------------------------------------------------------------------
# Upload
# -----------------------------------------------------------------------------

def upload_files_to_s3(files):
    """
    Upload local NDJSON files to S3, skipping objects that already exist.

    Example:
        S3_BUCKET_URL = s3://my-stock-data/raw/stocks
        Local file    = AAPL_2026-07-12.ndjson
        S3 key        = raw/stocks/AAPL_2026-07-12.ndjson
    """

    s3_url = os.getenv("S3_BUCKET_URL")

    if not s3_url.startswith("s3://"):
        raise ValueError(
            "Invalid S3_BUCKET_URL. Expected format: s3://bucket/prefix"
        )

    # Example: "s3://my-stock-data/raw/stocks" -> bucket = "my-stock-data"
    bucket = s3_url.replace("s3://", "").split("/")[0]

    # Example: "s3://my-stock-data/raw/stocks" -> prefix = "raw/stocks"
    # Prefix is the folder-like path under the bucket (S3 has no real folders).
    prefix_parts = s3_url.replace("s3://", "").split("/", 1)
    prefix = prefix_parts[1] if len(prefix_parts) > 1 else ""

    logger.info("Uploading files to bucket '%s'.", bucket)

    s3 = get_s3_client()

    # -------------------------------------------------------------------------
    # Step 1: List existing S3 objects ONCE (cheaper than head_object per file)
    # -------------------------------------------------------------------------
    # Real-world: walk the warehouse aisle once and write down every box label.
    # Then for each local file we only check that list instead of re-scanning.
    logger.info("Listing existing objects under prefix '%s'.", prefix or "(root)")

    # Set of full S3 keys already present, e.g. {"raw/stocks/AAPL_2026-07-11.ndjson"}
    # set = fast membership test: key in existing_keys  (O(1))
    existing_keys = set()

    # list_objects_v2 returns max 1000 keys per page.
    # Paginator automatically follows ContinuationToken until all pages are read.
    paginator = s3.get_paginator("list_objects_v2")
    list_kwargs = {"Bucket": bucket}
    if prefix:
        list_kwargs["Prefix"] = prefix

    for page in paginator.paginate(**list_kwargs):
        # Empty prefix/bucket may have no "Contents" key -> use [] to avoid crash
        for obj in page.get("Contents", []):
            # obj["Key"] is the full destination path string in S3
            existing_keys.add(obj["Key"])

    logger.info("Found %d existing object(s) in S3.", len(existing_keys))

    uploaded = 0
    skipped = 0
    failed = 0

    # -------------------------------------------------------------------------
    # Step 2: For each local file -> skip if key exists, else upload
    # -------------------------------------------------------------------------
    for file in files:

        # key = destination path in S3 (bucket is separate)
        # Example: prefix="raw/stocks", file.name="MSFT.ndjson"
        #          key = "raw/stocks/MSFT.ndjson"
        key = f"{prefix}/{file.name}" if prefix else file.name

        # Idempotent check: same key already in S3 -> do not overwrite
        if key in existing_keys:
            skipped += 1
            logger.info("Skipping '%s' | already exists at s3://%s/%s", file.name, bucket, key)
            continue

        logger.info("Uploading '%s'.", file.name)

        try:

            # "rb" = read binary (required for put_object Body)
            with open(file, "rb") as fp:

                # put_object always overwrites if the key exists.
                # We only reach here when the key was NOT in existing_keys.
                s3.put_object(
                    Bucket=bucket,
                    Key=key,
                    Body=fp,
                    ContentType="application/x-ndjson",
                )

            uploaded += 1
            # Keep in-memory set in sync so a duplicate key later in this run is skipped
            existing_keys.add(key)

            logger.info(
                "Upload successful | %s -> s3://%s/%s",
                file.name,
                bucket,
                key,
            )

        except ClientError:

            # AWS-side failure (permissions, missing bucket, network from AWS, etc.)
            failed += 1

            logger.exception(
                "AWS failed while uploading '%s'.",
                file.name,
            )

        except Exception:

            # Local/unexpected failure (file missing, disk error, etc.)
            failed += 1

            logger.exception(
                "Unexpected error while uploading '%s'.",
                file.name,
            )

    # Example second run of the same files:
    #   Upload Summary | Uploaded=0 | Skipped=3 | Failed=0
    logger.info(
        "Upload Summary | Uploaded=%d | Skipped=%d | Failed=%d",
        uploaded,
        skipped,
        failed,
    )


# -----------------------------------------------------------------------------
# Main
# -----------------------------------------------------------------------------

def main():

    logger.info("=" * 80)
    logger.info("Raw Stock Data Upload Pipeline Started")
    logger.info("=" * 80)

    try:

        validate_environment_variables()

        files = extract_raw_stock_data_batch_file_paths()

        if not files:

            logger.warning("No NDJSON files found for upload.")
            return

        upload_files_to_s3(files)

        logger.info("Pipeline completed successfully.")

    except Exception:

        logger.exception("Pipeline execution failed.")

        raise


if __name__ == "__main__":
    main()