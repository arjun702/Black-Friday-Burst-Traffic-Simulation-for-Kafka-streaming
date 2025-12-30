"""
Clogged Consumer - This consumer will get overwhelmed by burst traffic.
This demonstrates the problem before implementing solutions.
"""
import json
import time
from kafka import KafkaConsumer
from kafka.errors import KafkaError
import config

class CloggedConsumer:
    def __init__(self, consumer_id=1):
        self.consumer_id = consumer_id
        self.consumer = KafkaConsumer(
            config.KAFKA_TOPIC_BURST_TRAFFIC,
            bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
            group_id=f"{config.KAFKA_CONSUMER_GROUP}-clogged",
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            key_deserializer=lambda k: k.decode('utf-8') if k else None,
            # Consumer settings that will cause clogging
            max_poll_records=500,  # Small batch size
            enable_auto_commit=True,
            auto_commit_interval_ms=5000,
            # No backpressure handling
            fetch_min_bytes=1,
            fetch_max_wait_ms=500
        )
        self.processed_count = 0
        self.start_time = None
        
    def process_message(self, message):
        """
        Simulate message processing that takes time.
        This slow processing will cause the consumer to fall behind.
        """
        # Simulate processing time (e.g., database write, API call)
        time.sleep(config.CONSUMER_PROCESSING_TIME_MS / 1000.0)
        
        # Simulate some business logic
        event = message.value
        # In a real scenario, this might be:
        # - Writing to database
        # - Calling external API
        # - Complex data transformation
        
        self.processed_count += 1
        
        if self.processed_count % 100 == 0:
            print(f"Consumer {self.consumer_id}: Processed {self.processed_count} messages")
    
    def run(self):
        """Run the consumer - this will get clogged during burst traffic"""
        print(f"🚨 Consumer {self.consumer_id} starting (CLOGGED MODE)")
        print(f"   Processing time: {config.CONSUMER_PROCESSING_TIME_MS}ms per message")
        print(f"   Max poll records: 500")
        print(f"   ⚠️  This consumer will fall behind during burst traffic!\n")
        
        self.start_time = time.time()
        
        try:
            for message in self.consumer:
                try:
                    self.process_message(message)
                    
                    # Check lag periodically
                    if self.processed_count % 1000 == 0:
                        self.check_consumer_lag()
                        
                except Exception as e:
                    print(f"❌ Error processing message: {e}")
                    continue
                    
        except KeyboardInterrupt:
            elapsed = time.time() - self.start_time
            print(f"\n⚠️  Consumer {self.consumer_id} stopped")
            print(f"   Total processed: {self.processed_count} messages")
            print(f"   Runtime: {elapsed:.2f} seconds")
            print(f"   Throughput: {self.processed_count / elapsed:.2f} messages/second")
        except Exception as e:
            print(f"❌ Consumer error: {e}")
        finally:
            self.consumer.close()
    
    def check_consumer_lag(self):
        """Check and report consumer lag"""
        try:
            # Get partition assignments
            partitions = self.consumer.assignment()
            total_lag = 0
            
            for partition in partitions:
                # Get high watermark (latest offset)
                high_watermark = self.consumer.get_partition_metadata(partition).highwater
                # Get current position
                position = self.consumer.position(partition)
                lag = high_watermark - position
                total_lag += lag
            
            if total_lag > 0:
                print(f"⚠️  Consumer {self.consumer_id} LAG: {total_lag} messages behind")
        except Exception as e:
            # Lag checking might not work perfectly, but that's okay for demo
            pass

if __name__ == "__main__":
    import sys
    consumer_id = int(sys.argv[1]) if len(sys.argv) > 1 else 1
    
    consumer = CloggedConsumer(consumer_id=consumer_id)
    try:
        consumer.run()
    except Exception as e:
        print(f"Fatal error: {e}")

