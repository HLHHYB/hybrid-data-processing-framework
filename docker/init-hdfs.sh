#!/bin/bash

# Wait for HDFS to be ready
echo "Waiting for HDFS to be ready..."
while ! hdfs dfsadmin -report &> /dev/null; do
  echo "HDFS is not ready yet. Waiting..."
  sleep 5
done

echo "HDFS is ready. Creating directories..."

# Create necessary directories in HDFS
hdfs dfs -mkdir -p /user/hybrid-framework
hdfs dfs -mkdir -p /user/hybrid-framework/input
hdfs dfs -mkdir -p /user/hybrid-framework/output
hdfs dfs -mkdir -p /user/hybrid-framework/checkpoints
hdfs dfs -mkdir -p /user/hybrid-framework/temp

# Set permissions
hdfs dfs -chmod -R 755 /user/hybrid-framework

echo "HDFS directories created successfully:"
hdfs dfs -ls /user/hybrid-framework

# Copy sample data if exists
if [ -d "/opt/data" ]; then
  echo "Copying sample data to HDFS..."
  hdfs dfs -put /opt/data/* /user/hybrid-framework/input/ 2>/dev/null || true
  echo "Sample data copied (if any existed)"
fi

echo "HDFS initialization completed."