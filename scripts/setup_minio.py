#!/usr/bin/env python3
"""
MinIO Setup Script
==================
Creates required buckets in the local MinIO (S3-compatible) instance.
Run once after `docker compose up minio`.
"""

import logging
import time

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("minio-setup")

MINIO_ENDPOINT = "localhost:9000"
ACCESS_KEY = "minioadmin"
SECRET_KEY = "minioadmin123"

BUCKETS = [
    "healthcare-lake",       # Raw and processed data lake
    "healthcare-models",     # Saved ML models
    "healthcare-quality",    # Great Expectations results
    "healthcare-archive",    # Long-term cold storage
]

def setup_minio():
    try:
        from minio import Minio
        from minio.error import S3Error
    except ImportError:
        logger.error("minio package not installed. Run: pip install minio")
        return

    client = Minio(MINIO_ENDPOINT, access_key=ACCESS_KEY, secret_key=SECRET_KEY, secure=False)

    for bucket in BUCKETS:
        try:
            if not client.bucket_exists(bucket):
                client.make_bucket(bucket)
                logger.info(f"Created bucket: {bucket}")
            else:
                logger.info(f"Bucket already exists: {bucket}")
        except S3Error as e:
            logger.error(f"Failed to create bucket {bucket}: {e}")

    logger.info("MinIO setup complete!")
    logger.info(f"Console: http://localhost:9001  (minioadmin / minioadmin123)")


if __name__ == "__main__":
    # Wait for MinIO to be ready
    import requests
    for i in range(10):
        try:
            r = requests.get(f"http://{MINIO_ENDPOINT}/minio/health/live", timeout=3)
            if r.status_code == 200:
                break
        except Exception:
            pass
        logger.info(f"Waiting for MinIO... ({i+1}/10)")
        time.sleep(3)

    setup_minio()
