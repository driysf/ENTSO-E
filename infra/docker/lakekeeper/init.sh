#!/bin/sh
# Bootstraps Lakekeeper and registers the warehouse. Safe to run on every `make up`.
set -eu

api="$LAKEKEEPER_URL/management/v1"

# Retries server errors: after Postgres restarts, Lakekeeper's first query can fail.
get() {
    curl --silent --show-error --fail --retry 5 --retry-delay 2 "$api/$1"
}

post() {
    curl --silent --show-error --fail-with-body --header 'Content-Type: application/json' \
        --data-binary @- "$api/$1"
    echo
}

if get info | grep -q '"bootstrapped":true'; then
    echo "Lakekeeper is already bootstrapped"
else
    echo '{"accept-terms-of-use": true}' | post bootstrap
fi

if get warehouse | grep -q '"name":"lakehouse"'; then
    echo "Warehouse already exists"
    exit 0
fi

post warehouse <<JSON
{
  "warehouse-name": "lakehouse",
  "storage-profile": {
    "type": "s3",
    "flavor": "s3-compat",
    "bucket": "lakehouse",
    "key-prefix": "warehouse",
    "region": "local",
    "endpoint": "http://seaweedfs:8333",
    "path-style-access": true,
    "sts-enabled": true,
    "sts-role-arn": "arn:aws:iam::000000000000:role/LakehouseVended",
    "remote-signing-enabled": false
  },
  "storage-credential": {
    "type": "s3",
    "credential-type": "access-key",
    "access-key-id": "$S3_ACCESS_KEY",
    "secret-access-key": "$S3_SECRET_KEY"
  }
}
JSON
