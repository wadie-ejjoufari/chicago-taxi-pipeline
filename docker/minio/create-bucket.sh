#!/bin/sh
# Creates the lake bucket, idempotent.
# Retries because MinIO can still refuse connections just after its first healthy probe.
set -eu

attempt=1
max_attempts=30
until mc alias set lake http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1; do
    if [ "$attempt" -ge "$max_attempts" ]; then
        echo "MinIO not reachable after $max_attempts attempts" >&2
        exit 1
    fi
    attempt=$((attempt + 1))
    sleep 2
done

mc mb --ignore-existing "lake/$LAKE_BUCKET"
echo "bucket $LAKE_BUCKET ready"
