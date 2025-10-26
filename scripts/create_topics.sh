#!/usr/bin/env bash
set -e
echo "Creating Kafka topic: user-activity"
kafka-topics --bootstrap-server kafka:9092 --create --topic user-activity --partitions 3 --replication-factor 1 || true
kafka-topics --bootstrap-server kafka:9092 --list
