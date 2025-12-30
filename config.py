import os
from dotenv import load_dotenv

load_dotenv()

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
KAFKA_TOPIC_BURST_TRAFFIC = os.getenv('KAFKA_TOPIC_BURST_TRAFFIC', 'black-friday-events')
KAFKA_TOPIC_PROCESSED = os.getenv('KAFKA_TOPIC_PROCESSED', 'processed-events')
KAFKA_CONSUMER_GROUP = os.getenv('KAFKA_CONSUMER_GROUP', 'burst-traffic-consumers')

# Burst Traffic Simulation
NORMAL_TRAFFIC_RATE = 100  # messages per second
BURST_TRAFFIC_RATE = 1000  # messages per second during Black Friday (reduced for demo)
BURST_DURATION_SECONDS = 60  # 1 minute of burst traffic (reduced for demo)

# Consumer Configuration
CONSUMER_BATCH_SIZE = 1000
CONSUMER_PROCESSING_TIME_MS = 50  # Time to process each message (simulated) - reduced for better throughput

# Spark Configuration
SPARK_APP_NAME = "BurstTrafficProcessor"
SPARK_BACKPRESSURE_ENABLED = True
SPARK_MAX_RATE_PER_PARTITION = 1000

