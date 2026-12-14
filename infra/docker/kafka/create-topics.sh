#!/bin/sh
# Creates the topics if they do not exist yet. Safe to run again.
set -eu

/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists \
  --topic meter-readings --partitions 6 --replication-factor 1 \
  --config retention.ms=172800000 --config retention.bytes=536870912 --config segment.bytes=67108864
