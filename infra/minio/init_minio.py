import os
import time
import urllib.request

import boto3
from botocore.exceptions import ClientError

ENDPOINT = "http://minio:9000"
USER = os.environ["MINIO_ROOT_USER"]
PASSWORD = os.environ["MINIO_ROOT_PASSWORD"]
BUCKET = os.environ.get("MINIO_BUCKET", "weather-lake")

print("[minio-init] Waiting for MinIO health endpoint...", flush=True)
for attempt in range(1, 31):
    try:
        with urllib.request.urlopen(f"{ENDPOINT}/minio/health/live", timeout=3) as resp:
            if resp.status == 200:
                break
    except Exception:
        pass
    time.sleep(2)
else:
    raise RuntimeError("MinIO did not become healthy in time")

s3 = boto3.client(
    "s3",
    endpoint_url=ENDPOINT,
    aws_access_key_id=USER,
    aws_secret_access_key=PASSWORD,
    region_name="us-east-1",
)

try:
    s3.head_bucket(Bucket=BUCKET)
    print(f"[minio-init] Bucket '{BUCKET}' already exists.", flush=True)
except ClientError:
    s3.create_bucket(Bucket=BUCKET)
    print(f"[minio-init] Created bucket '{BUCKET}'.", flush=True)

print("[minio-init] MinIO initialization completed.", flush=True)
