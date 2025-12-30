# Black Friday Burst Traffic Simulation
![unnamed](https://github.com/user-attachments/assets/343c53ff-877a-43a8-8829-7a7941b98061)

A data engineering project that simulates and solves the **Black Friday burst traffic problem** - sudden spikes in events that can overwhelm Kafka consumers and processing systems.

## Problem Statement

During events like Black Friday, e-commerce platforms experience sudden traffic spikes (10-100x normal traffic). This can cause:
- Kafka consumers to fall behind and get clogged
- Data loss if retention is insufficient
- Processing bottlenecks in Spark/streaming jobs
- System failures and poor user experience

## Solutions Implemented

This project demonstrates three key solutions:

1. **Autoscaling Consumers** - Multiple consumers that can scale up/down to handle traffic
2. **Kafka Retention Buffers** - Proper retention settings to prevent data loss
3. **Spark Backpressure Handling** - Automatic rate limiting and adaptive processing

## Project Structure

```
.
├── docker-compose.yml              # Kafka and Zookeeper setup
├── requirements.txt                # Python dependencies
├── config.py                       # Configuration settings
│
├── producer_burst_traffic.py       # Simulates Black Friday traffic
├── consumer_clogged.py             # Problem: Single clogged consumer
│
├── consumer_autoscaling.py         # Solution 1: Autoscaling consumers
├── kafka_retention_config.py      # Solution 2: Retention buffers
├── spark_backpressure.py          # Solution 3: Spark backpressure
│
├── run_problem_demo.py            # Run problem demonstration
├── run_solution_demo.py           # Run solution demonstration
└── README.md                      # This file
```

## Prerequisites

- Docker and Docker Compose
- Python 3.8+
- Java 8+ (for Spark)

## Setup

### 1. Start Kafka Infrastructure

```bash
docker-compose up -d
```

This starts:
- Zookeeper (port 2181)
- Kafka (port 9092)
- Kafka UI (port 8080) - Web interface at http://localhost:8080

### 2. Install Python Dependencies

```bash
pip install -r requirements.txt
```

### 3. Verify Kafka is Running

```bash
docker ps
```

You should see `zookeeper`, `kafka`, and `kafka-ui` containers running.

## Usage

### Problem Demonstration

Demonstrate the clogged Kafka intake problem:

```bash
# Terminal 1: Start the clogged consumer
python consumer_clogged.py

# Terminal 2: Start burst traffic producer
python producer_burst_traffic.py
```

**What happens:**
- Producer sends 10,000 messages/second for 5 minutes
- Single consumer processes only ~10 messages/second
- Consumer falls far behind, creating massive lag
- Messages accumulate in Kafka

### Solution 1: Autoscaling Consumers

Scale up consumers to handle burst traffic:

```bash
# Configure Kafka retention first
python kafka_retention_config.py

# Start multiple consumers (3 in this example)
python consumer_autoscaling.py 3
```

**Benefits:**
- Multiple consumers process messages in parallel
- Each consumer handles a partition
- Throughput scales linearly with number of consumers
- Can dynamically scale up/down based on traffic

### Solution 2: Kafka Retention Buffers

Configure Kafka to retain messages during traffic spikes:

```bash
python kafka_retention_config.py
```

**Configuration:**
- Retention: 24 hours or 10GB per partition
- Segments: 1GB segments, 1 hour rotation
- Compression: Snappy for better throughput
- Partitions: 3 (for parallel processing)

**Benefits:**
- Data retained during burst traffic
- Consumers can catch up even if they fall behind
- No data loss during traffic spikes
- Efficient cleanup with segmented storage

### Solution 3: Spark Backpressure Handling

Use Spark Streaming with automatic backpressure:

```bash
# Terminal 1: Start Spark streaming
python spark_backpressure.py

# Terminal 2: Start producer
python producer_burst_traffic.py
```

**Features:**
- Automatic rate limiting (`maxRatePerPartition`)
- Adaptive batch sizing based on processing time
- Watermarking for late-arriving data
- Dynamic partition coalescing
- Checkpointing for fault tolerance

**Backpressure Configuration:**
```python
spark.streaming.backpressure.enabled = true
spark.streaming.kafka.maxRatePerPartition = 1000
spark.sql.streaming.adaptive.enabled = true
```

## Complete Demo

### Run Problem Demo

```bash
python run_problem_demo.py
```

### Run Solution Demo

```bash
python run_solution_demo.py
```

## Configuration

Edit `config.py` to adjust:

- **Traffic rates**: `NORMAL_TRAFFIC_RATE`, `BURST_TRAFFIC_RATE`
- **Burst duration**: `BURST_DURATION_SECONDS`
- **Consumer settings**: `CONSUMER_BATCH_SIZE`, `CONSUMER_PROCESSING_TIME_MS`
- **Spark settings**: `SPARK_MAX_RATE_PER_PARTITION`

## Monitoring

### Kafka UI

Access Kafka UI at http://localhost:8080 to:
- View topics and partitions
- Monitor consumer groups and lag
- Inspect messages
- Check topic configurations

### Consumer Lag

The consumers print lag information periodically. High lag indicates the consumer is falling behind.

### Spark Metrics

Spark provides built-in metrics for:
- Processing rate
- Batch processing time
- Input rate vs processing rate
- Backpressure adjustments

## How It Works

### Problem Scenario

1. **Normal Traffic**: 100 messages/second
2. **Burst Traffic**: 10,000 messages/second (100x increase)
3. **Single Consumer**: Processes 10 messages/second
4. **Result**: Consumer falls behind, lag accumulates

### Solution 1: Autoscaling

- **Multiple Consumers**: 3 consumers = 30 messages/second
- **Partition Assignment**: Kafka distributes partitions across consumers
- **Scaling**: Can add/remove consumers dynamically
- **Result**: Throughput scales with consumer count

### Solution 2: Retention Buffers

- **Buffer Period**: 24 hours retention
- **Buffer Size**: 10GB per partition
- **Segmentation**: Efficient storage and cleanup
- **Result**: Consumers can catch up later, no data loss

### Solution 3: Spark Backpressure

- **Rate Limiting**: Caps input rate per partition
- **Adaptive Processing**: Adjusts batch size automatically
- **Watermarking**: Handles late data gracefully
- **Result**: System stays stable, processes at sustainable rate

## Production Considerations

### Autoscaling

In production, use:
- **Kubernetes HPA** (Horizontal Pod Autoscaler)
- **AWS Auto Scaling Groups**
- **Consumer lag monitoring** to trigger scaling
- **Graceful shutdown** for scaling down

### Kafka Configuration

For production:
- Increase replication factor (3+)
- Use `min.insync.replicas` for durability
- Monitor disk usage and retention
- Set up alerts for high lag

### Spark Configuration

For production:
- Tune `maxRatePerPartition` based on processing capacity
- Enable checkpointing for fault tolerance
- Monitor Spark UI for performance metrics
- Use structured streaming for better guarantees

## Troubleshooting

### Kafka Connection Issues

```bash
# Check if Kafka is running
docker ps | grep kafka

# Check Kafka logs
docker logs kafka

# Restart Kafka
docker-compose restart kafka
```

### Consumer Not Receiving Messages

- Check topic exists: `docker exec kafka kafka-topics --list --bootstrap-server localhost:9092`
- Check consumer group: Use Kafka UI or `kafka-consumer-groups` command
- Verify bootstrap servers in config

### Spark Issues

- Ensure Java is installed: `java -version`
- Check Spark logs for errors
- Verify Kafka connectivity from Spark
- Check checkpoint directory permissions

## References

- [Kafka Documentation](https://kafka.apache.org/documentation/)
- [Spark Structured Streaming](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html)
- [Kafka Best Practices](https://kafka.apache.org/documentation/#bestpractices)

## License

This project is for educational purposes.

