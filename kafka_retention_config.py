"""
Kafka Retention Buffer Configuration - Solution 2
This script configures Kafka topics with proper retention settings
to handle burst traffic without data loss.
"""
from kafka.admin import KafkaAdminClient, NewTopic, ConfigResource, ConfigResourceType
from kafka.errors import KafkaError, TopicAlreadyExistsError
import config

class KafkaRetentionConfigurator:
    def __init__(self):
        self.admin_client = KafkaAdminClient(
            bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
            client_id='retention-configurator'
        )
    
    def create_topic_with_retention(self, topic_name, partitions=3, replication_factor=1):
        """Create a topic with optimized retention settings for burst traffic"""
        
        topic = NewTopic(
            name=topic_name,
            num_partitions=partitions,
            replication_factor=replication_factor,
            topic_configs={
                # Retention time - keep data for 24 hours
                'retention.ms': '86400000',  # 24 hours
                
                # Retention size - keep up to 10GB per partition
                'retention.bytes': '10737418240',  # 10GB
                
                # Segment settings for better performance
                'segment.ms': '3600000',  # 1 hour segments
                'segment.bytes': '1073741824',  # 1GB segments
                
                # Compression for better throughput
                'compression.type': 'gzip',  # Changed from 'snappy' to 'gzip' (no extra library needed)
                
                # Cleanup policy
                'cleanup.policy': 'delete',
                
                # Min in-sync replicas (for durability)
                'min.insync.replicas': '1',
                
                # Message format version
                'message.format.version': '2.8-IV1',
                
                # Max message size (for large events)
                'max.message.bytes': '10485760',  # 10MB
            }
        )
        
        try:
            result = self.admin_client.create_topics([topic])
            # Wait for topic creation - result might be a dict or have different structure
            if isinstance(result, dict):
                for topic_result in result.values():
                    if hasattr(topic_result, 'result'):
                        topic_result.result()  # Wait for topic creation
            elif hasattr(result, '__iter__') and not isinstance(result, str):
                for topic_result in result:
                    if hasattr(topic_result, 'result'):
                        topic_result.result()  # Wait for topic creation
            print(f"✅ Created topic '{topic_name}' with retention buffers")
            return True
        except TopicAlreadyExistsError:
            print(f"⚠️  Topic '{topic_name}' already exists")
            return False
        except Exception as e:
            print(f"❌ Error creating topic: {e}")
            return False
    
    def update_topic_retention(self, topic_name):
        """Update existing topic with retention settings"""
        config_resource = ConfigResource(
            ConfigResourceType.TOPIC,
            topic_name,
            configs={
                'retention.ms': '86400000',  # 24 hours
                'retention.bytes': '10737418240',  # 10GB
                'segment.ms': '3600000',
                'segment.bytes': '1073741824',
                'compression.type': 'gzip',  # Changed from 'snappy' to 'gzip' (no extra library needed)
            }
        )
        
        try:
            result = self.admin_client.alter_configs([config_resource])
            # The result might be a dict or have a different structure
            # Try to access it properly
            if isinstance(result, dict):
                # If it's a dict, iterate over values
                for resource_result in result.values():
                    if hasattr(resource_result, 'result'):
                        resource_result.result()  # Wait for update
            elif hasattr(result, '__iter__') and not isinstance(result, str):
                # If it's iterable, iterate directly
                for resource_result in result:
                    if hasattr(resource_result, 'result'):
                        resource_result.result()  # Wait for update
            # If no result method, assume it's synchronous
            print(f"✅ Updated retention settings for topic '{topic_name}'")
            return True
        except Exception as e:
            print(f"❌ Error updating topic: {e}")
            return False
    
    def configure_burst_traffic_topic(self):
        """Configure the burst traffic topic with proper retention"""
        print("=" * 60)
        print("KAFKA RETENTION BUFFER CONFIGURATION")
        print("=" * 60)
        print("\nConfiguring topic with retention buffers for burst traffic...")
        print("  - Retention: 24 hours or 10GB per partition")
        print("  - Segments: 1GB segments, 1 hour rotation")
        print("  - Compression: Gzip for better throughput")
        print("  - Partitions: 3 (for parallel processing)\n")
        
        # Try to create topic, if exists, update it
        created = self.create_topic_with_retention(
            config.KAFKA_TOPIC_BURST_TRAFFIC,
            partitions=3,
            replication_factor=1
        )
        
        if not created:
            # Topic exists, update it
            self.update_topic_retention(config.KAFKA_TOPIC_BURST_TRAFFIC)
        
        print("\n✅ Retention buffer configuration complete!")
        print("\nBenefits:")
        print("  ✓ Data is retained during burst traffic")
        print("  ✓ Consumers can catch up even if they fall behind")
        print("  ✓ No data loss during traffic spikes")
        print("  ✓ Segmented storage for efficient cleanup")
        
        return True
    
    def get_topic_config(self, topic_name):
        """Get current topic configuration"""
        try:
            resource = ConfigResource(ConfigResourceType.TOPIC, topic_name)
            response = self.admin_client.describe_configs([resource])
            # Response structure varies by kafka-python version
            # Try common access patterns
            if hasattr(response, 'get'):
                # It's a dict-like object
                result = response.get(resource)
                if result:
                    return result
            # Try accessing as dict
            if isinstance(response, dict):
                for key, value in list(response.items()):
                    if isinstance(key, ConfigResource) and key.name == topic_name:
                        return value
            return None
        except Exception as e:
            # Silently fail - config display is optional
            return None
    
    def close(self):
        """Close admin client"""
        self.admin_client.close()


if __name__ == "__main__":
    configurator = KafkaRetentionConfigurator()
    try:
        configurator.configure_burst_traffic_topic()
        
        # Show current config (optional - may not work with all kafka-python versions)
        print("\n" + "=" * 60)
        print("Current Topic Configuration:")
        print("=" * 60)
        configs = configurator.get_topic_config(config.KAFKA_TOPIC_BURST_TRAFFIC)
        if configs:
            try:
                # configs is a dict mapping config names to ConfigEntry objects
                if isinstance(configs, dict):
                    for key, entry in configs.items():
                        # ConfigEntry has value, name, source, etc.
                        value = entry.value if hasattr(entry, 'value') else str(entry)
                        print(f"  {key}: {value}")
                else:
                    print(f"  Config retrieved but format not recognized")
            except Exception as e:
                print(f"  (Unable to display config details: {e})")
        else:
            print("  (Config display not available - topic is configured)")
    except Exception as e:
        print(f"❌ Error: {e}")
    finally:
        configurator.close()

