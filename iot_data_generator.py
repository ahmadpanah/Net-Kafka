"""
IoT Data Generator
Simulates different IoT workload patterns for testing Net-Kafka
Implements workload patterns from Section 4.3 of the paper
"""

import time
import json
import random
import numpy as np
from kafka import KafkaProducer
from kafka.errors import KafkaError
import logging
from typing import Dict, Callable
import argparse
from datetime import datetime

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class IoTDataGenerator:
    """
    Generates synthetic IoT data streams with various patterns
    """
    
    def __init__(self, bootstrap_servers: str, topic: str):
        """
        Initialize IoT data generator
        
        Args:
            bootstrap_servers: Kafka broker address
            topic: Kafka topic to produce to
        """
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        
        # Initialize Kafka producer with default settings
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None
        )
        
        # Message counter
        self.messages_sent = 0
        self.start_time = time.time()
        
        logger.info(f"IoT Data Generator initialized")
        logger.info(f"  Broker: {bootstrap_servers}")
        logger.info(f"  Topic: {topic}")
    
    def generate_sensor_data(self, sensor_id: str, sensor_type: str) -> Dict:
        """
        Generate a single sensor reading
        
        Args:
            sensor_id: Unique sensor identifier
            sensor_type: Type of sensor (temperature, humidity, etc.)
        
        Returns:
            Dictionary with sensor data
        """
        timestamp = datetime.utcnow().isoformat()
        
        # Generate realistic sensor values based on type
        if sensor_type == 'temperature':
            value = round(20 + random.gauss(0, 5), 2)
            unit = 'celsius'
        elif sensor_type == 'humidity':
            value = round(max(0, min(100, 60 + random.gauss(0, 15))), 2)
            unit = 'percent'
        elif sensor_type == 'pressure':
            value = round(1013 + random.gauss(0, 10), 2)
            unit = 'hPa'
        elif sensor_type == 'motion':
            value = random.choice([0, 1])
            unit = 'binary'
        else:
            value = round(random.uniform(0, 100), 2)
            unit = 'unknown'
        
        return {
            'sensor_id': sensor_id,
            'sensor_type': sensor_type,
            'value': value,
            'unit': unit,
            'timestamp': timestamp,
            'location': {
                'lat': round(51.5074 + random.uniform(-0.1, 0.1), 6),
                'lon': round(-0.1278 + random.uniform(-0.1, 0.1), 6)
            }
        }
    
    def send_message(self, data: Dict, key: str = None):
        """
        Send a message to Kafka
        
        Args:
            data: Message data
            key: Optional message key for partitioning
        """
        try:
            future = self.producer.send(self.topic, value=data, key=key)
            # Wait for send to complete (with timeout)
            future.get(timeout=10)
            
            self.messages_sent += 1
            
            if self.messages_sent % 100 == 0:
                elapsed = time.time() - self.start_time
                rate = self.messages_sent / elapsed
                logger.info(f"Sent {self.messages_sent} messages "
                          f"({rate:.1f} msg/s)")
                
        except KafkaError as e:
            logger.error(f"Failed to send message: {e}")
    
    def periodic_monitoring(self, rate: float = 10, duration: float = 60):
        """
        Pattern 1: Periodic Monitoring
        Constant low-rate stream (Section 4.3)
        
        Args:
            rate: Messages per second
            duration: Duration in seconds
        """
        logger.info(f"Starting Periodic Monitoring pattern: {rate} msg/s for {duration}s")
        
        interval = 1.0 / rate
        end_time = time.time() + duration
        
        sensor_id = f"sensor_{random.randint(1000, 9999)}"
        
        while time.time() < end_time:
            data = self.generate_sensor_data(sensor_id, 'temperature')
            self.send_message(data, key=sensor_id)
            
            time.sleep(interval)
        
        logger.info("Periodic Monitoring pattern completed")
    
    def burst_events(self, burst_rate: float = 2000, burst_duration: float = 60,
                    idle_duration: float = 120):
        """
        Pattern 2: Burst Events
        Sudden spikes (Section 4.3)
        
        Args:
            burst_rate: Messages per second during burst
            burst_duration: Duration of burst in seconds
            idle_duration: Duration of idle period in seconds
        """
        logger.info(f"Starting Burst Events pattern: {burst_rate} msg/s bursts")
        
        while True:
            # Idle period
            logger.info(f"Idle period ({idle_duration}s)...")
            time.sleep(idle_duration)
            
            # Burst period
            logger.info(f"BURST! ({burst_rate} msg/s for {burst_duration}s)")
            interval = 1.0 / burst_rate
            end_time = time.time() + burst_duration
            
            while time.time() < end_time:
                sensor_id = f"alarm_{random.randint(1, 100)}"
                data = self.generate_sensor_data(sensor_id, 'motion')
                data['alert'] = True
                data['priority'] = 'high'
                
                self.send_message(data, key=sensor_id)
                time.sleep(interval)
    
    def heterogeneous_mix(self, avg_rate: float = 100, duration: float = 300):
        """
        Pattern 3: Heterogeneous Mix
        Poisson arrivals with varying message sizes (Section 4.3)
        
        Args:
            avg_rate: Average message rate (lambda for Poisson)
            duration: Duration in seconds
        """
        logger.info(f"Starting Heterogeneous Mix pattern: λ={avg_rate} msg/s")
        
        end_time = time.time() + duration
        
        sensor_types = ['temperature', 'humidity', 'pressure', 'motion']
        
        while time.time() < end_time:
            # Poisson inter-arrival time
            interval = np.random.exponential(1.0 / avg_rate)
            time.sleep(interval)
            
            # Random sensor
            sensor_id = f"sensor_{random.randint(1, 50)}"
            sensor_type = random.choice(sensor_types)
            
            data = self.generate_sensor_data(sensor_id, sensor_type)
            
            # Occasionally add large binary blobs (images)
            if random.random() < 0.1:
                # Simulate image data (base64 would be larger, but this is for size)
                data['image'] = {
                    'width': 640,
                    'height': 480,
                    'format': 'jpeg',
                    'data': 'X' * random.randint(5000, 20000)  # Simulate large payload
                }
            
            self.send_message(data, key=sensor_id)
        
        logger.info("Heterogeneous Mix pattern completed")
    
    def variable_load(self, duration: float = 600):
        """
        Pattern 4: Variable Load (Sine wave)
        Simulates diurnal patterns
        
        Args:
            duration: Duration in seconds
        """
        logger.info(f"Starting Variable Load pattern (sine wave)")
        
        start_time = time.time()
        end_time = start_time + duration
        
        base_rate = 100  # Base message rate
        amplitude = 80   # Variation amplitude
        period = 120     # Period in seconds
        
        while time.time() < end_time:
            elapsed = time.time() - start_time
            
            # Sine wave: rate = base + amplitude * sin(2π * t / period)
            current_rate = base_rate + amplitude * np.sin(2 * np.pi * elapsed / period)
            current_rate = max(10, current_rate)  # Keep positive
            
            interval = 1.0 / current_rate
            
            sensor_id = f"sensor_{random.randint(1, 20)}"
            data = self.generate_sensor_data(sensor_id, random.choice([
                'temperature', 'humidity', 'pressure'
            ]))
            
            self.send_message(data, key=sensor_id)
            time.sleep(interval)
        
        logger.info("Variable Load pattern completed")
    
    def close(self):
        """Close the producer"""
        self.producer.flush()
        self.producer.close()
        
        elapsed = time.time() - self.start_time
        avg_rate = self.messages_sent / elapsed if elapsed > 0 else 0
        
        logger.info(f"Generator closed")
        logger.info(f"  Total messages: {self.messages_sent}")
        logger.info(f"  Average rate: {avg_rate:.1f} msg/s")


def main():
    """Command-line interface for data generator"""
    parser = argparse.ArgumentParser(
        description='IoT Data Generator for Net-Kafka Testing'
    )
    parser.add_argument(
        '--broker',
        type=str,
        default='localhost:9092',
        help='Kafka broker address (default: localhost:9092)'
    )
    parser.add_argument(
        '--topic',
        type=str,
        default='iot-data',
        help='Kafka topic (default: iot-data)'
    )
    parser.add_argument(
        '--pattern',
        type=str,
        choices=['periodic', 'burst', 'heterogeneous', 'variable'],
        default='heterogeneous',
        help='Workload pattern to generate'
    )
    parser.add_argument(
        '--rate',
        type=float,
        default=100,
        help='Message rate (msg/s) for applicable patterns'
    )
    parser.add_argument(
        '--duration',
        type=float,
        default=300,
        help='Duration in seconds (0 for infinite)'
    )
    
    args = parser.parse_args()
    
    # Create generator
    generator = IoTDataGenerator(args.broker, args.topic)
    
    try:
        # Run selected pattern
        if args.pattern == 'periodic':
            generator.periodic_monitoring(rate=args.rate, duration=args.duration)
        elif args.pattern == 'burst':
            generator.burst_events(burst_rate=args.rate)
        elif args.pattern == 'heterogeneous':
            generator.heterogeneous_mix(avg_rate=args.rate, duration=args.duration)
        elif args.pattern == 'variable':
            generator.variable_load(duration=args.duration)
    except KeyboardInterrupt:
        logger.info("\nReceived interrupt, shutting down...")
    finally:
        generator.close()


if __name__ == "__main__":
    main()
