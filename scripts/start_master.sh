#!/bin/bash

set -e

MASTER_IP="10.140.0.2"
PROJECT_DIR="$HOME/spark-rdd-project"

cd "$PROJECT_DIR"

# Build Docker image if it does not exist
if ! docker image inspect spark-rdd:1.0 > /dev/null 2>&1; then
    docker build -t spark-rdd:1.0 .
fi

# Start existing container
if docker container inspect spark-master > /dev/null 2>&1; then
    docker start spark-master
    exit 0
fi

# Create Master container
docker run -d \
    --name spark-master \
    --network host \
    -e SPARK_MASTER_OPTS="-Dspark.worker.timeout=10" \
    -e SPARK_LOCAL_IP="$MASTER_IP" \
    -v "$PROJECT_DIR/src:/app" \
    --entrypoint /opt/spark/bin/spark-class \
    spark-rdd:1.0 \
    org.apache.spark.deploy.master.Master \
    --host "$MASTER_IP" \
    --port 7077 \
    --webui-port 8080

echo "[INFO] Spark Master started."
