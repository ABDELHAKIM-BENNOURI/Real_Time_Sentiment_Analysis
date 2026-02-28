#!/bin/bash

echo "Starting YouTube Live Sentiment Analysis..."

# Check for .env
if [ ! -f .env ]; then
    echo "Error: .env file not found!"
    exit 1
fi

# Build and Start Containers
docker-compose up --build -d

echo "Services started. Waiting for Hive Metastore..."
sleep 20

# Initialize Hive Table
echo "Initializing Hive Schema..."
# Using 'docker exec -i' to accept stdin from host
if docker compose ps | grep -q "hive-server"; then
    cat scripts/init_hive.hql | docker exec -i hive-server beeline -u jdbc:hive2://localhost:10000 -n hive
else
    echo "Hive server not running!"
fi

# Note: The Spark Streaming Job is automatically started by docker-compose 
# as defined in the 'command' section of the 'spark-streaming-job' service.

echo "------------------------------------------------"
echo "Project is running!"
echo "Streamlit Dashboard: http://localhost:8501"
echo "Spark Master:        http://localhost:8080"
echo "Hadoop Namenode:     http://localhost:9870"
echo "------------------------------------------------"
echo "Logs:"
echo "Kafka Producer: docker compose logs -f kafka-producer"
echo "Spark Job:      docker compose logs -f spark-streaming-job"

