"""
Kafka Producer that simulates Black Friday burst traffic.
This producer will generate a sudden spike in events to simulate the problem.
"""
import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError
import config

class BurstTrafficProducer:
    def __init__(self):
        self.producer = KafkaProducer(
            bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            # Producer settings for high throughput
            batch_size=16384,
            linger_ms=10,
            compression_type='gzip',  # Changed from 'snappy' to 'gzip' (built-in, no extra library needed)
            acks=1,  # Leader acknowledgment for better throughput
            retries=3
        )
        self.topic = config.KAFKA_TOPIC_BURST_TRAFFIC
        
    def generate_event(self, user_id=None, event_type=None):
        """Generate a simulated e-commerce event"""
        event_types = ['page_view', 'add_to_cart', 'checkout', 'purchase', 'search']
        products = ['laptop', 'phone', 'headphones', 'watch', 'tablet', 'camera']
        
        event = {
            'timestamp': datetime.now().isoformat(),
            'user_id': user_id or f"user_{random.randint(1, 100000)}",
            'event_type': event_type or random.choice(event_types),
            'product_id': random.choice(products),
            'price': round(random.uniform(10.0, 2000.0), 2),
            'session_id': f"session_{random.randint(1, 50000)}"
        }
        return event
    
    def send_normal_traffic(self, duration_seconds=60, rate_per_second=config.NORMAL_TRAFFIC_RATE):
        """Send normal traffic at a steady rate"""
        print(f"📊 Sending normal traffic at {rate_per_second} messages/second for {duration_seconds} seconds...")
        start_time = time.time()
        message_count = 0
        
        while time.time() - start_time < duration_seconds:
            batch_start = time.time()
            batch_count = 0
            
            # Send messages in this second
            while batch_count < rate_per_second and (time.time() - batch_start) < 1.0:
                event = self.generate_event()
                future = self.producer.send(
                    self.topic,
                    key=event['user_id'],
                    value=event
                )
                message_count += 1
                batch_count += 1
                
                # Add small delay to maintain rate
                time.sleep(1.0 / rate_per_second)
            
            # Wait for the rest of the second if we finished early
            elapsed = time.time() - batch_start
            if elapsed < 1.0:
                time.sleep(1.0 - elapsed)
        
        self.producer.flush()
        print(f"✅ Sent {message_count} messages in normal traffic mode")
        return message_count
    
    def send_burst_traffic(self, duration_seconds=config.BURST_DURATION_SECONDS, 
                          rate_per_second=config.BURST_TRAFFIC_RATE):
        """Send burst traffic simulating Black Friday spike"""
        print(f"🚨 BLACK FRIDAY BURST TRAFFIC! Sending {rate_per_second} messages/second for {duration_seconds} seconds...")
        print("⚠️  This will overwhelm a single consumer!")
        
        start_time = time.time()
        message_count = 0
        batch_size = 100  # Send in batches for efficiency
        
        while time.time() - start_time < duration_seconds:
            # Send a batch of messages
            futures = []
            for _ in range(batch_size):
                event = self.generate_event()
                future = self.producer.send(
                    self.topic,
                    key=event['user_id'],
                    value=event
                )
                futures.append(future)
                message_count += 1
            
            # Wait to maintain rate
            time.sleep(batch_size / rate_per_second)
            
            # Print progress every 10 seconds
            elapsed = time.time() - start_time
            if int(elapsed) % 10 == 0 and elapsed > 0:
                print(f"   ⏱️  {int(elapsed)}s elapsed, {message_count} messages sent")
        
        self.producer.flush()
        print(f"✅ Burst traffic complete! Sent {message_count} messages")
        return message_count
    
    def run_simulation(self):
        """Run a complete simulation: normal -> burst -> normal"""
        print("=" * 60)
        print("BLACK FRIDAY TRAFFIC SIMULATION")
        print("=" * 60)
        
        # Phase 1: Normal traffic
        print("\n📈 Phase 1: Normal Traffic (30 seconds)")
        self.send_normal_traffic(duration_seconds=30, rate_per_second=config.NORMAL_TRAFFIC_RATE)
        time.sleep(2)
        
        # Phase 2: Burst traffic (Black Friday)
        print("\n🔥 Phase 2: BURST TRAFFIC - Black Friday (5 minutes)")
        self.send_burst_traffic(duration_seconds=config.BURST_DURATION_SECONDS, 
                               rate_per_second=config.BURST_TRAFFIC_RATE)
        time.sleep(2)
        
        # Phase 3: Return to normal
        print("\n📉 Phase 3: Return to Normal Traffic (30 seconds)")
        self.send_normal_traffic(duration_seconds=30, rate_per_second=config.NORMAL_TRAFFIC_RATE)
        
        print("\n" + "=" * 60)
        print("Simulation complete!")
        print("=" * 60)
        
        self.producer.close()

if __name__ == "__main__":
    producer = BurstTrafficProducer()
    try:
        producer.run_simulation()
    except KeyboardInterrupt:
        print("\n⚠️  Producer stopped by user")
        producer.producer.close()
    except Exception as e:
        print(f"❌ Error: {e}")
        producer.producer.close()

