#!/bin/bash

echo "Starting Docker and Kafka..."

# Check if Colima is running
if ! colima status > /dev/null 2>&1; then
    echo "Starting Colima (Docker runtime)..."
    colima start
    echo "Waiting for Docker to be ready..."
    sleep 5
fi

# Check if Docker is accessible
if ! docker info > /dev/null 2>&1; then
    echo "❌ Docker is not accessible. Please ensure Colima is running: colima start"
    exit 1
fi

echo "✅ Docker is running"
echo ""

# Start Kafka infrastructure
echo "📦 Starting Kafka infrastructure..."
docker-compose up -d

echo ""
echo "⏳ Waiting for Kafka to be ready..."
sleep 10

# Check if containers are running
if docker ps | grep -q kafka && docker ps | grep -q zookeeper; then
    echo "✅ Kafka infrastructure is running!"
    echo ""
    echo "Services:"
    echo "  - Zookeeper: localhost:2181"
    echo "  - Kafka: localhost:9092"
    echo "  - Kafka UI: http://localhost:8080"
    echo ""
    docker ps --filter "name=kafka" --filter "name=zookeeper" --filter "name=kafka-ui" --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
else
    echo "❌ Failed to start Kafka infrastructure"
    echo "Check logs with: docker-compose logs"
    exit 1
fi

