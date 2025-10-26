#!/usr/bin/env bash
set -e
host="${1:-kafka}"
port="${2:-9092}"
echo "Waiting for $host:$port ..."
for i in {1..60}; do
  if (echo > /dev/tcp/$host/$port) >/dev/null 2>&1; then
    echo "Kafka is up"
    exit 0
  fi
  sleep 1
done
echo "Timeout waiting for Kafka"; exit 1
