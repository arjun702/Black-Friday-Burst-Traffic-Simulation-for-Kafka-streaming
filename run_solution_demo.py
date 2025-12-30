"""
Run the complete solution demonstration
"""
import subprocess
import sys
import time
import signal
import os
import threading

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
    print("BLACK FRIDAY BURST TRAFFIC - SOLUTION DEMONSTRATION")
    print("=" * 60)
    
    print("\nStep 1: Configure Kafka retention buffers...")
    input("Press Enter to configure Kafka...")
    run_command("python kafka_retention_config.py")
    
    print("\n" + "=" * 60)
    print("Step 2: Start autoscaling consumers...")
    print("Starting 3 consumers to handle burst traffic...")
    input("Press Enter to start consumers...")
    
    consumer_process = run_command("python consumer_autoscaling.py 3", background=True)
    
    time.sleep(5)
    
    print("\n" + "=" * 60)
    print("Step 3: Start burst traffic producer...")
    print("This time, the autoscaling consumers should handle it!")
    input("Press Enter to start producer...")
    
    producer_process = run_command("python producer_burst_traffic.py", background=False)
    
    print("\n✅ Solution demonstration complete!")
    print("\nThe autoscaling consumers should have handled the burst traffic.")
    print("\nPress Ctrl+C to stop consumers...")
    
    try:
        consumer_process.wait()
    except KeyboardInterrupt:
        print("\n⚠️  Stopping consumers...")
        consumer_process.terminate()
        consumer_process.wait()
    
    print("\n" + "=" * 60)
    print("For Spark backpressure demonstration:")
    print("  Run: python spark_backpressure.py")
    print("  (In a separate terminal, run the producer)")

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n⚠️  Demo stopped by user")

