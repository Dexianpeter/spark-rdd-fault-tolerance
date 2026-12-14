#!/bin/bash

set -e

MASTER_IP="10.140.0.2"

if (( $# )); then
    echo "Usage: $0" >&2
    exit 2
fi

docker exec -it spark-master \
    /opt/spark/bin/spark-submit \
    --master "spark://$MASTER_IP:7077" \
    --deploy-mode client \
    --conf spark.driver.host="$MASTER_IP" \
    --conf spark.driver.bindAddress=0.0.0.0 \
    --conf spark.speculation=false \
    --executor-memory 1g \
    --executor-cores 1 \
    --total-executor-cores 2 \
    /app/demo_wide.py
