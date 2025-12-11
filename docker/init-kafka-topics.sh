#!/bin/bash

# Wait for Kafka to be ready
echo "Waiting for Kafka to be ready..."
while ! kafka-topics --bootstrap-server kafka:9092 --list &> /dev/null; do
  echo "Kafka is not ready yet. Waiting..."
  sleep 5
done

echo "Kafka is ready. Creating topics..."

# Create topics for the hybrid framework
kafka-topics --bootstrap-server kafka:9092 --create --topic input-stream --partitions 3 --replication-factor 1 --if-not-exists
kafka-topics --bootstrap-server kafka:9092 --create --topic output-stream --partitions 3 --replication-factor 1 --if-not-exists
kafka-topics --bootstrap-server kafka:9092 --create --topic spark-results --partitions 1 --replication-factor 1 --if-not-exists
kafka-topics --bootstrap-server kafka:9092 --create --topic flink-results --partitions 1 --replication-factor 1 --if-not-exists
kafka-topics --bootstrap-server kafka:9092 --create --topic job-status --partitions 1 --replication-factor 1 --if-not-exists

echo "Topics created successfully:"
kafka-topics --bootstrap-server kafka:9092 --list

echo "Topic details:"
kafka-topics --bootstrap-server kafka:9092 --describe --topic input-stream
kafka-topics --bootstrap-server kafka:9092 --describe --topic output-stream
kafka-topics --bootstrap-server kafka:9092 --describe --topic spark-results
kafka-topics --bootstrap-server kafka:9092 --describe --topic flink-results
kafka-topics --bootstrap-server kafka:9092 --describe --topic job-status