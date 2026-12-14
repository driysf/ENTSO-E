#!/bin/sh
# Creates the topics and applies their settings, also to topics that exist. Safe to run again.
set -eu

day_ms=86400000

# usage: topic <name> <partitions> <days to keep> <bytes to keep per partition, -1 for no limit>
topic() {
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists \
    --topic "$1" --partitions "$2" --replication-factor 1
  # LogAppendTime: the timestamp is when the broker stored the event, whatever the producer says.
  /opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka:9092 --alter --topic "$1" --add-config \
    "message.timestamp.type=LogAppendTime,retention.ms=$(($3 * day_ms)),retention.bytes=$4,segment.bytes=67108864"
}

topic meter-readings 6 2 536870912
topic meter-readings-dlq 1 30 -1
topic meter-readings-replay 6 2 -1
topic meter-readings-replay-dlq 1 2 -1
