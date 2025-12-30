# Scaling Guide for Burst Traffic

## Current Configuration

After adjustments:
- **Burst Traffic Rate**: 1,000 messages/second
- **Consumer Processing**: 50ms per message = 20 messages/second per consumer
- **3 Consumers**: ~60 messages/second capacity
- **Gap**: Still 16x overload (1,000 vs 60)

## Solutions to Handle the Load

### Option 1: Scale Up Consumers (Recommended)

**With 3 consumers**: ~60 msg/sec capacity
**To handle 1,000 msg/sec**: Need ~50 consumers

```bash
# Scale to 10 consumers
python consumer_autoscaling.py 10

# Or scale to 20 consumers
python consumer_autoscaling.py 20
```

### Option 2: Reduce Burst Rate

Edit `config.py`:
```python
BURST_TRAFFIC_RATE = 500  # More manageable rate
```

### Option 3: Optimize Consumer Processing

Edit `config.py`:
```python
CONSUMER_PROCESSING_TIME_MS = 10  # Much faster processing (10x improvement)
```

With 10ms processing:
- 1 consumer = 100 msg/sec
- 3 consumers = 300 msg/sec
- 10 consumers = 1,000 msg/sec ✅

### Option 4: Use Spark with Backpressure

Spark automatically adjusts rate:
```bash
python spark_backpressure.py
```

## Recommended Configuration for Demo

For a good demonstration that shows the problem and solution:

1. **Moderate burst rate**: 500-1000 msg/sec
2. **Faster processing**: 10-20ms per message
3. **Scale consumers**: 5-10 consumers

This shows:
- Single consumer gets overwhelmed
- Multiple consumers handle it
- Scaling is the solution

## Production Considerations

In production:
- **Monitor consumer lag** - trigger autoscaling when lag > threshold
- **Use Kubernetes HPA** or **AWS Auto Scaling**
- **Optimize processing** - async, batching, connection pooling
- **Use Spark** for heavy processing workloads

