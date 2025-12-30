"""
Autoscaling Consumer - Solution 1: Multiple consumers that can scale up/down
This demonstrates how multiple consumers can handle burst traffic.
"""
import json
import time
import threading
from kafka import KafkaConsumer
from kafka.errors import KafkaError
import config

class AutoscalingConsumer:
    def __init__(self, consumer_id=1):
        self.consumer_id = consumer_id
        self.consumer = KafkaConsumer(
            config.KAFKA_TOPIC_BURST_TRAFFIC,
            bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
            group_id=f"{config.KAFKA_CONSUMER_GROUP}-autoscaling",
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            key_deserializer=lambda k: k.decode('utf-8') if k else None,
            # Optimized consumer settings for better throughput
            max_poll_records=5000,  # Larger batch size
            enable_auto_commit=False,  # Manual commit for better control
            fetch_min_bytes=1024,  # Wait for more data
            fetch_max_wait_ms=500,
            # Consumer timeout
            session_timeout_ms=30000,
            heartbeat_interval_ms=3000
        )
        self.processed_count = 0
        self.start_time = None
        self.commit_interval = 100  # Commit every 100 messages
        
    def process_message(self, message):
        """
        Process message with optimized handling.
        Uses batch processing where possible.
        """
        # Simulate processing (but faster than clogged consumer)
        # In production, this might use async processing, connection pooling, etc.
        event = message.value
        # Simulate faster processing - optimized for throughput
        time.sleep(config.CONSUMER_PROCESSING_TIME_MS / 1000.0)
        
        self.processed_count += 1
        
    def process_batch(self, messages):
        """Process a batch of messages more efficiently"""
        for message in messages:
            self.process_message(message)
        
        # Commit after batch
        self.consumer.commit()
        
        if self.processed_count % 1000 == 0:
            print(f"✅ Consumer {self.consumer_id}: Processed {self.processed_count} messages")
    
    def run(self):
        """Run the autoscaling consumer"""
        print(f"🚀 Consumer {self.consumer_id} starting (AUTOSCALING MODE)")
        print(f"   Optimized batch processing enabled")
        print(f"   Max poll records: 5000")
        print(f"   Manual commit for better control\n")
        
        self.start_time = time.time()
        batch = []
        
        try:
            for message in self.consumer:
                batch.append(message)
                
                # Process in batches for efficiency
                if len(batch) >= self.commit_interval:
                    self.process_batch(batch)
                    batch = []
                    
                # Check lag periodically
                if self.processed_count % 5000 == 0:
                    self.check_consumer_lag()
                    
        except KeyboardInterrupt:
            # Process remaining batch
            if batch:
                self.process_batch(batch)
            
            elapsed = time.time() - self.start_time
            print(f"\n✅ Consumer {self.consumer_id} stopped")
            print(f"   Total processed: {self.processed_count} messages")
            print(f"   Runtime: {elapsed:.2f} seconds")
            if elapsed > 0:
                print(f"   Throughput: {self.processed_count / elapsed:.2f} messages/second")
        except Exception as e:
            print(f"❌ Consumer error: {e}")
        finally:
            self.consumer.close()
    
    def check_consumer_lag(self):
        """Check and report consumer lag"""
        try:
            partitions = self.consumer.assignment()
            total_lag = 0
            
            for partition in partitions:
                try:
                    # Get partition metadata
                    metadata = self.consumer.list_consumer_group_offsets()
                    # This is simplified - in production use proper lag monitoring
                    pass
                except:
                    pass
            
            print(f"📊 Consumer {self.consumer_id}: {self.processed_count} messages processed")
        except Exception as e:
            pass


class ConsumerScaler:
    """
    Manages scaling consumers up and down based on traffic.
    In production, this would integrate with Kubernetes, AWS Auto Scaling, etc.
    """
    def __init__(self, min_consumers=1, max_consumers=10):
        self.min_consumers = min_consumers
        self.max_consumers = max_consumers
        self.consumers = []
        self.running = False
        
    def start_consumer(self, consumer_id):
        """Start a new consumer instance"""
        consumer = AutoscalingConsumer(consumer_id=consumer_id)
        thread = threading.Thread(target=consumer.run, daemon=True)
        thread.start()
        self.consumers.append((consumer, thread))
        print(f"🚀 Scaled UP: Started consumer {consumer_id}")
        
    def scale_up(self, target_count):
        """Scale up to target number of consumers"""
        current_count = len(self.consumers)
        if target_count > current_count and target_count <= self.max_consumers:
            for i in range(current_count, target_count):
                self.start_consumer(i + 1)
                
    def scale_down(self, target_count):
        """Scale down to target number of consumers"""
        # In production, gracefully stop consumers
        # For demo, we'll just print
        current_count = len(self.consumers)
        if target_count < current_count and target_count >= self.min_consumers:
            print(f"📉 Scaled DOWN: Reducing to {target_count} consumers")
            # In real implementation, signal consumers to stop gracefully


def run_autoscaling_consumers(num_consumers=3):
    """
    Run multiple consumers to demonstrate autoscaling solution.
    In production, this would be managed by orchestration tools.
    """
    print("=" * 60)
    print("AUTOSCALING CONSUMERS SOLUTION")
    print("=" * 60)
    print(f"Starting {num_consumers} consumers to handle burst traffic...\n")
    
    threads = []
    consumers = []
    
    for i in range(1, num_consumers + 1):
        consumer = AutoscalingConsumer(consumer_id=i)
        thread = threading.Thread(target=consumer.run, daemon=True)
        thread.start()
        threads.append(thread)
        consumers.append(consumer)
        time.sleep(1)  # Stagger startup
    
    try:
        # Keep running
        for thread in threads:
            thread.join()
    except KeyboardInterrupt:
        print("\n⚠️  Stopping all consumers...")
        for consumer in consumers:
            consumer.consumer.close()


if __name__ == "__main__":
    import sys
    num_consumers = int(sys.argv[1]) if len(sys.argv) > 1 else 3
    
    if num_consumers == 1:
        # Single consumer mode
        consumer = AutoscalingConsumer(consumer_id=1)
        consumer.run()
    else:
        # Multiple consumers mode
        run_autoscaling_consumers(num_consumers)

