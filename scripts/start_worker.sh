#!/bin/bash

set -e

MASTER_IP="10.140.0.2"
WORKER_ID="$1"
WORKER_IP="$2"
PROJECT_DIR="$HOME/spark-rdd-project"

if [ "$#" -ne 2 ]; then
    echo "Usage: $0 <worker_id> <worker_ip>"
    exit 1
fi

CONTAINER_NAME="spark-worker-$WORKER_ID"

cd "$PROJECT_DIR"

# Build Docker image if it does not exist
if ! docker image inspect spark-rdd:1.0 > /dev/null 2>&1; then
    docker build -t spark-rdd:1.0 .
fi

# Start existing container
if docker container inspect "$CONTAINER_NAME" > /dev/null 2>&1; then
    docker start "$CONTAINER_NAME"
    exit 0
fi

# Create Worker container
docker run -d \
    --name "$CONTAINER_NAME" \
    --network host \
    -e SPARK_WORKER_OPTS="-Dspark.worker.timeout=10" \
    -e SPARK_LOCAL_IP="$WORKER_IP" \
    --entrypoint /opt/spark/bin/spark-class \
    spark-rdd:1.0 \
    org.apache.spark.deploy.worker.Worker \
    --host "$WORKER_IP" \
    --cores 1 \
    --memory 2G \
    --webui-port 8081 \
    "spark://$MASTER_IP:7077"

echo "[INFO] Worker $WORKER_ID started."
