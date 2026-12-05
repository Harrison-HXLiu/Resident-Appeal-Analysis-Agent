#!/bin/sh
set -eu

export MC_CONFIG_DIR=/tmp/.mc
POLICY_FILE="/tmp/app-policy.json"

cleanup() {
    rm -rf "$MC_CONFIG_DIR" "$POLICY_FILE"
}
trap cleanup EXIT

: "${MINIO_ENDPOINT:?MINIO_ENDPOINT is required}"
: "${MINIO_ROOT_USER:?MINIO_ROOT_USER is required}"
: "${MINIO_ROOT_PASSWORD:?MINIO_ROOT_PASSWORD is required}"
: "${MINIO_APP_ACCESS_KEY:?MINIO_APP_ACCESS_KEY is required}"
: "${MINIO_APP_SECRET_KEY:?MINIO_APP_SECRET_KEY is required}"

MINIO_APP_POLICY_NAME="${MINIO_APP_POLICY_NAME:-resident-appeal-app-rw}"
MINIO_BUCKETS="${MINIO_BUCKETS:-appeals-raw,appeals-processed,appeals-reports,appeals-exports}"

check_min_len() {
    val="$1"
    min="$2"
    label="$3"
    len=$(printf '%s' "$val" | wc -c | tr -d ' ')
    if [ "$len" -lt "$min" ]; then
        echo "ERROR: $label must be at least $min characters." >&2
        exit 1
    fi
}

check_min_len "$MINIO_ROOT_USER" 3 "MINIO_ROOT_USER"
check_min_len "$MINIO_ROOT_PASSWORD" 8 "MINIO_ROOT_PASSWORD"
check_min_len "$MINIO_APP_ACCESS_KEY" 3 "MINIO_APP_ACCESS_KEY"
check_min_len "$MINIO_APP_SECRET_KEY" 8 "MINIO_APP_SECRET_KEY"

echo "Waiting for MinIO at $MINIO_ENDPOINT..."
attempt=0
max_attempts=30
while [ "$attempt" -lt "$max_attempts" ]; do
    if mc alias set local "$MINIO_ENDPOINT" "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1; then
        break
    fi
    attempt=$((attempt + 1))
    sleep 2
done

if [ "$attempt" -eq "$max_attempts" ]; then
    echo "ERROR: Failed to authenticate with MinIO after $max_attempts attempts." >&2
    exit 1
fi

# Build bucket-scoped least-privilege IAM policy dynamically
bucket_arns=""
object_arns=""
first_bucket=""

old_ifs="$IFS"
IFS=','
for raw_bucket in $MINIO_BUCKETS; do
    bucket=$(printf '%s' "$raw_bucket" | tr -d '[:space:]')
    if [ -z "$bucket" ]; then
        continue
    fi
    if [ -z "$first_bucket" ]; then
        first_bucket="$bucket"
    fi

    echo "Ensuring bucket '$bucket' exists and has private access..."
    mc mb --ignore-existing "local/$bucket"
    mc anonymous set none "local/$bucket"

    if [ -n "$bucket_arns" ]; then
        bucket_arns="${bucket_arns},
        \"arn:aws:s3:::${bucket}\""
        object_arns="${object_arns},
        \"arn:aws:s3:::${bucket}/*\""
    else
        bucket_arns="\"arn:aws:s3:::${bucket}\""
        object_arns="\"arn:aws:s3:::${bucket}/*\""
    fi
done
IFS="$old_ifs"

if [ -z "$first_bucket" ]; then
    echo "ERROR: MINIO_BUCKETS must specify at least one bucket." >&2
    exit 1
fi

cat > "$POLICY_FILE" <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetBucketLocation",
        "s3:ListBucket"
      ],
      "Resource": [
        ${bucket_arns}
      ]
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:AbortMultipartUpload",
        "s3:ListMultipartUploadParts"
      ],
      "Resource": [
        ${object_arns}
      ]
    }
  ]
}
EOF

echo "Applying MinIO IAM policy '$MINIO_APP_POLICY_NAME'..."
mc admin policy create local "$MINIO_APP_POLICY_NAME" "$POLICY_FILE"

echo "Ensuring MinIO application user '$MINIO_APP_ACCESS_KEY' exists..."
mc admin user add local "$MINIO_APP_ACCESS_KEY" "$MINIO_APP_SECRET_KEY"

echo "Attaching policy '$MINIO_APP_POLICY_NAME' to '$MINIO_APP_ACCESS_KEY'..."
mc admin policy attach local "$MINIO_APP_POLICY_NAME" --user "$MINIO_APP_ACCESS_KEY"

echo "Verifying application credentials against bucket '$first_bucket'..."
mc alias set appverify "$MINIO_ENDPOINT" "$MINIO_APP_ACCESS_KEY" "$MINIO_APP_SECRET_KEY" >/dev/null
mc ls "appverify/$first_bucket" >/dev/null

echo "MinIO initialization and application authentication verification succeeded."
