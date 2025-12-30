# Quick Start Guide

## 1. Initial Setup (One-time)

```bash
# Make setup script executable (if needed)
chmod +x setup.sh

# Run setup
./setup.sh
```

This will:
- Start Kafka, Zookeeper, and Kafka UI
- Install Python dependencies

## 2. Configure Kafka Retention

```bash
python kafka_retention_config.py
```

## 3. Run Problem Demonstration

**Terminal 1:**
```bash
python consumer_clogged.py
```

**Terminal 2:**
```bash
python producer_burst_traffic.py
```

Watch the consumer fall behind! It processes ~10 msg/sec but receives 10,000 msg/sec.

## 4. Run Solution Demonstrations

### Solution 1: Autoscaling Consumers

**Terminal 1:**
```bash
python consumer_autoscaling.py 3
```

**Terminal 2:**
```bash
python producer_burst_traffic.py
```

Multiple consumers handle the load!

### Solution 2: Kafka Retention (Already configured)

The retention buffers ensure no data loss even if consumers fall behind.

### Solution 3: Spark Backpressure

**Terminal 1:**
```bash
python spark_backpressure.py
```

**Terminal 2:**
```bash
python producer_burst_traffic.py
```

Spark automatically adjusts processing rate!

## Monitoring

- **Kafka UI**: http://localhost:8080
  - View topics, partitions, consumer groups
  - Monitor lag and throughput

- **Consumer Logs**: Watch terminal output for processing rates and lag

## Stop Everything

```bash
# Stop Kafka
docker-compose down

# Stop consumers: Ctrl+C in their terminals
```

## Troubleshooting

**Kafka not starting?**
```bash
docker-compose logs kafka
docker-compose restart
```

**Consumer not receiving messages?**
- Check Kafka is running: `docker ps`
- Verify topic exists in Kafka UI
- Check bootstrap servers in `config.py`

**Python import errors?**
```bash
pip install -r requirements.txt
```

