#!/bin/sh
# Renders the IAM config from the environment, then starts SeaweedFS.
set -eu
umask 077
signing_key=$(printf '%s' "$S3_STS_SIGNING_KEY" | base64 | tr -d '\n')
sed -e "s|\${S3_ACCESS_KEY}|$S3_ACCESS_KEY|" \
    -e "s|\${S3_SECRET_KEY}|$S3_SECRET_KEY|" \
    -e "s|\${RAW_S3_ACCESS_KEY}|$RAW_S3_ACCESS_KEY|" \
    -e "s|\${RAW_S3_SECRET_KEY}|$RAW_S3_SECRET_KEY|" \
    -e "s|\${ML_S3_ACCESS_KEY}|$ML_S3_ACCESS_KEY|" \
    -e "s|\${ML_S3_SECRET_KEY}|$ML_S3_SECRET_KEY|" \
    -e "s|\${S3_STS_SIGNING_KEY}|$signing_key|" \
    /etc/seaweedfs/iam.template.json > /tmp/iam.json

# -ip is the node's identity: the default is the container IP, which changes between restarts.
# Everything that is not the S3 gateway is switched off; Lakekeeper is the Iceberg catalog.
exec weed mini -dir=/data -bucket=lakehouse,raw,mlflow -ip=seaweedfs -ip.bind=0.0.0.0 \
    -s3.config=/tmp/iam.json -s3.iam.config=/tmp/iam.json \
    -s3.port.iceberg=0 -s3.port.lance=0 -webdav=false -admin.ui=false -mq.broker=false
