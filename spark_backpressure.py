"""
Spark Backpressure Handling - Solution 3
This demonstrates how Spark Streaming handles backpressure during burst traffic.
"""
import json
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, count, sum as spark_sum
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
import config

class SparkBackpressureProcessor:
    def __init__(self):
        # Backpressure configuration for handling burst traffic
        self.spark = SparkSession.builder \
            .appName(config.SPARK_APP_NAME) \
            .config("spark.sql.streaming.checkpointLocation", "/tmp/spark-checkpoint") \
            .config("spark.sql.streaming.adaptive.enabled", "true") \
            .config("spark.sql.streaming.adaptive.maxNumMicroBatches", "10") \
            .config("spark.sql.streaming.adaptive.coalescePartitions.enabled", "true") \
            .config("spark.sql.streaming.adaptive.coalescePartitions.minPartitionNum", "1") \
            .config("spark.sql.streaming.adaptive.coalescePartitions.initialPartitionNum", "3") \
            .config("spark.sql.streaming.adaptive.advisoryPartitionSizeInBytes", "64MB") \
            .config("spark.streaming.backpressure.enabled", str(config.SPARK_BACKPRESSURE_ENABLED).lower()) \
            .config("spark.streaming.backpressure.initialRate", "1000") \
            .config("spark.streaming.kafka.maxRatePerPartition", str(config.SPARK_MAX_RATE_PER_PARTITION)) \
            .config("spark.streaming.kafka.consumer.poll.ms", "512") \
            .config("spark.streaming.kafka.consumer.fetch.min.bytes", "1024") \
            .config("spark.streaming.kafka.consumer.fetch.max.wait.ms", "500") \
            .getOrCreate()
        
        self.spark.sparkContext.setLogLevel("WARN")
        
        # Define schema for events
        self.event_schema = StructType([
            StructField("timestamp", StringType(), True),
            StructField("user_id", StringType(), True),
            StructField("event_type", StringType(), True),
            StructField("product_id", StringType(), True),
            StructField("price", DoubleType(), True),
            StructField("session_id", StringType(), True)
        ])
    
    def create_kafka_stream(self):
        """Create a Kafka stream with backpressure handling"""
        print("=" * 60)
        print("SPARK BACKPRESSURE HANDLING")
        print("=" * 60)
        print("\nCreating Kafka stream with backpressure enabled...")
        print(f"  - Max rate per partition: {config.SPARK_MAX_RATE_PER_PARTITION}")
        print(f"  - Backpressure enabled: {config.SPARK_BACKPRESSURE_ENABLED}")
        print(f"  - Adaptive streaming: enabled")
        print(f"  - Checkpoint location: /tmp/spark-checkpoint\n")
        
        df = self.spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP_SERVERS) \
            .option("subscribe", config.KAFKA_TOPIC_BURST_TRAFFIC) \
            .option("startingOffsets", "latest") \
            .option("maxOffsetsPerTrigger", config.SPARK_MAX_RATE_PER_PARTITION * 3) \
            .option("failOnDataLoss", "false") \
            .load()
        
        # Parse JSON values
        parsed_df = df.select(
            col("key").cast("string").alias("key"),
            from_json(col("value").cast("string"), self.event_schema).alias("data"),
            col("timestamp").alias("kafka_timestamp")
        ).select(
            "key",
            "data.*",
            "kafka_timestamp"
        )
        
        return parsed_df
    
    def process_stream(self, df):
        """Process the stream with aggregations"""
        # Convert timestamp string to timestamp
        from pyspark.sql.functions import to_timestamp
        
        processed_df = df.withColumn(
            "event_timestamp",
            to_timestamp(col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSS")
        )
        
        # Windowed aggregations
        windowed_df = processed_df \
            .withWatermark("event_timestamp", "1 minute") \
            .groupBy(
                window(col("event_timestamp"), "1 minute"),
                col("event_type")
            ) \
            .agg(
                count("*").alias("event_count"),
                spark_sum("price").alias("total_revenue")
            )
        
        return windowed_df
    
    def write_to_console(self, df):
        """Write results to console (for demo)"""
        query = df.writeStream \
            .outputMode("update") \
            .format("console") \
            .option("truncate", "false") \
            .option("numRows", "20") \
            .trigger(processingTime='10 seconds') \
            .start()
        
        return query
    
    def write_to_kafka(self, df):
        """Write processed results back to Kafka"""
        # Convert to JSON for output
        from pyspark.sql.functions import to_json, struct
        
        output_df = df.select(
            to_json(struct("*")).alias("value")
        )
        
        query = output_df.writeStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP_SERVERS) \
            .option("topic", config.KAFKA_TOPIC_PROCESSED) \
            .option("checkpointLocation", "/tmp/spark-checkpoint-output") \
            .trigger(processingTime='10 seconds') \
            .start()
        
        return query
    
    def run(self, output_mode="console"):
        """Run the Spark streaming job with backpressure"""
        print("🚀 Starting Spark Streaming with Backpressure Handling\n")
        
        # Create stream
        stream_df = self.create_kafka_stream()
        
        # Process stream
        processed_df = self.process_stream(stream_df)
        
        # Start query
        if output_mode == "console":
            query = self.write_to_console(processed_df)
        else:
            query = self.write_to_kafka(processed_df)
        
        print("✅ Spark Streaming started!")
        print("   Backpressure will automatically adjust processing rate")
        print("   Press Ctrl+C to stop\n")
        
        try:
            query.awaitTermination()
        except KeyboardInterrupt:
            print("\n⚠️  Stopping Spark Streaming...")
            query.stop()
        finally:
            self.spark.stop()
    
    def explain_backpressure(self):
        """Explain how backpressure works"""
        print("=" * 60)
        print("HOW SPARK BACKPRESSURE WORKS")
        print("=" * 60)
        print("""
1. Rate Limiting:
   - Spark limits the number of records processed per batch
   - maxRatePerPartition controls the maximum rate per partition
   - Prevents overwhelming downstream processing

2. Adaptive Processing:
   - Spark automatically adjusts batch sizes based on processing time
   - If processing is slow, batch size decreases
   - If processing is fast, batch size increases

3. Watermarking:
   - Handles late-arriving data
   - Prevents unbounded state growth
   - Allows for out-of-order event processing

4. Checkpointing:
   - Saves progress to handle failures
   - Enables exactly-once processing semantics
   - Allows recovery from crashes

5. Dynamic Partition Coalescing:
   - Combines small partitions for efficiency
   - Reduces overhead during low traffic
   - Maintains performance during high traffic
        """)


if __name__ == "__main__":
    import sys
    
    processor = SparkBackpressureProcessor()
    
    if len(sys.argv) > 1 and sys.argv[1] == "--explain":
        processor.explain_backpressure()
    else:
        output_mode = sys.argv[1] if len(sys.argv) > 1 else "console"
        try:
            processor.run(output_mode=output_mode)
        except Exception as e:
            print(f"❌ Error: {e}")
            processor.spark.stop()

