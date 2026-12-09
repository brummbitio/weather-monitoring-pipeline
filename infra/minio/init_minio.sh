#!/bin/sh
set -eu

echo "[minio-init] Configuring alias..."
mc alias set local http://minio:9000 "${MINIO_ROOT_USER}" "${MINIO_ROOT_PASSWORD}"

echo "[minio-init] Creating bucket ${MINIO_BUCKET}..."
mc mb --ignore-existing "local/${MINIO_BUCKET}"

echo "[minio-init] Creating scoped ETL policy and user..."
cat > /tmp/weather_etl_policy.json <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetBucketLocation",
        "s3:ListBucket"
      ],
      "Resource": ["arn:aws:s3:::${MINIO_BUCKET}"]
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject"
      ],
      "Resource": ["arn:aws:s3:::${MINIO_BUCKET}/*"]
    }
  ]
}
EOF

mc admin policy create local weather-etl-rw /tmp/weather_etl_policy.json || true
mc admin user add local "${MINIO_ETL_ACCESS_KEY}" "${MINIO_ETL_SECRET_KEY}" || true
mc admin policy attach local weather-etl-rw --user "${MINIO_ETL_ACCESS_KEY}" || true

echo "[minio-init] MinIO initialization completed."
