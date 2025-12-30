#!/bin/bash

echo "=========================================="
echo "Black Friday Burst Traffic Project Setup"
echo "=========================================="
echo ""

# Check if Docker is running
if ! docker info > /dev/null 2>&1; then
    echo "❌ Docker is not running. Please start Docker and try again."
    exit 1
fi

echo "✅ Docker is running"
echo ""

# Start Kafka infrastructure
echo "📦 Starting Kafka infrastructure (Zookeeper, Kafka, Kafka UI)..."
docker-compose up -d

echo ""
echo "⏳ Waiting for Kafka to be ready..."
sleep 10

# Check if containers are running
if docker ps | grep -q kafka && docker ps | grep -q zookeeper; then
    echo "✅ Kafka infrastructure is running"
else
    echo "❌ Failed to start Kafka infrastructure"
    exit 1
fi

# Install Python dependencies
echo ""
echo "📦 Installing Python dependencies..."
if command -v pip3 &> /dev/null; then
    pip3 install -r requirements.txt
elif command -v pip &> /dev/null; then
    pip install -r requirements.txt
else
    echo "❌ pip not found. Please install Python and pip."
    exit 1
fi

echo ""
echo "✅ Setup complete!"
echo ""
echo "Next steps:"
echo "  1. Configure Kafka retention: python kafka_retention_config.py"
echo "  2. Run problem demo: python run_problem_demo.py"
echo "  3. Run solution demo: python run_solution_demo.py"
echo ""
echo "Kafka UI: http://localhost:8080"
echo ""

