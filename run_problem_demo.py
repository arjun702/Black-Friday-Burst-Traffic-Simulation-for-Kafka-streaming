"""
Run the problem demonstration: Clogged Kafka intake during burst traffic
"""
import subprocess
import sys
import time
import signal
import os

def run_command(command, background=False):
    """Run a command in a subprocess"""
    if background:
        return subprocess.Popen(
            command,
            shell=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE
        )
    else:
        return subprocess.run(command, shell=True)

def main():
    print("=" * 60)
    print("BLACK FRIDAY BURST TRAFFIC - PROBLEM DEMONSTRATION")
    print("=" * 60)
    print("\nThis will demonstrate the clogged Kafka intake problem.")
    print("Make sure Kafka is running (docker-compose up -d)\n")
    
    input("Press Enter to start the clogged consumer...")
    
    # Start clogged consumer
    print("\n🚨 Starting clogged consumer...")
    consumer_process = run_command("python consumer_clogged.py", background=True)
    
    time.sleep(3)
    
    print("\n📊 Starting burst traffic producer...")
    print("   This will send 10,000 messages/second for 5 minutes")
    print("   The consumer will get overwhelmed!\n")
    
    input("Press Enter to start the producer...")
    
    # Start producer
    producer_process = run_command("python producer_burst_traffic.py", background=False)
    
    print("\n⚠️  Producer finished. Consumer may still be processing...")
    print("   Press Ctrl+C to stop the consumer\n")
    
    try:
        consumer_process.wait()
    except KeyboardInterrupt:
        print("\n⚠️  Stopping consumer...")
        consumer_process.terminate()
        consumer_process.wait()
    
    print("\n✅ Problem demonstration complete!")
    print("\nNext steps:")
    print("  1. Run: python kafka_retention_config.py")
    print("  2. Run: python consumer_autoscaling.py 3")
    print("  3. Run: python spark_backpressure.py")

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n⚠️  Demo stopped by user")

