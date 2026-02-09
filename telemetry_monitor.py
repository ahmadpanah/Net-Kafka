"""
Telemetry Monitor
Collects network metrics and Kafka performance metrics
"""

import time
import psutil
import subprocess
import re
from typing import Dict, Optional
import logging
from kafka.admin import KafkaAdminClient
from kafka import KafkaConsumer
import threading
from collections import deque

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class NetworkMonitor:
    """
    Monitors network conditions (RTT, packet loss)
    """
    
    def __init__(self, target_host: str = "8.8.8.8"):
        """
        Initialize network monitor
        
        Args:
            target_host: Host to ping for RTT measurement
        """
        self.target_host = target_host
        self.rtt_history = deque(maxlen=100)
        self.loss_history = deque(maxlen=100)
        
    def measure_rtt(self) -> float:
        """
        Measure Round Trip Time using ping
        
        Returns:
            RTT in milliseconds
        """
        try:
            # Ping command (works on Linux/Mac)
            cmd = f"ping -c 4 -W 2 {self.target_host}"
            output = subprocess.check_output(cmd, shell=True, 
                                            stderr=subprocess.STDOUT,
                                            timeout=5)
            output = output.decode('utf-8')
            
            # Parse RTT from output
            # Example: rtt min/avg/max/mdev = 10.123/15.456/20.789/3.456 ms
            match = re.search(r'rtt min/avg/max/mdev = [\d.]+/([\d.]+)/', output)
            if match:
                rtt = float(match.group(1))
                self.rtt_history.append(rtt)
                return rtt
            
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired, Exception) as e:
            logger.warning(f"Failed to measure RTT: {e}")
        
        # Return default or average
        return 50.0 if not self.rtt_history else sum(self.rtt_history) / len(self.rtt_history)
    
    def measure_packet_loss(self) -> float:
        """
        Measure packet loss rate
        
        Returns:
            Packet loss rate (0.0 to 1.0)
        """
        try:
            cmd = f"ping -c 10 -W 2 {self.target_host}"
            output = subprocess.check_output(cmd, shell=True,
                                            stderr=subprocess.STDOUT,
                                            timeout=10)
            output = output.decode('utf-8')
            
            # Parse packet loss
            # Example: 10 packets transmitted, 9 received, 10% packet loss
            match = re.search(r'([\d.]+)% packet loss', output)
            if match:
                loss_pct = float(match.group(1))
                loss_rate = loss_pct / 100.0
                self.loss_history.append(loss_rate)
                return loss_rate
                
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired, Exception) as e:
            logger.warning(f"Failed to measure packet loss: {e}")
        
        return 0.01 if not self.loss_history else sum(self.loss_history) / len(self.loss_history)
    
    def get_metrics(self) -> Dict:
        """
        Get current network metrics
        
        Returns:
            Dictionary with rtt and packet_loss
        """
        return {
            'rtt': self.measure_rtt(),
            'packet_loss': self.measure_packet_loss()
        }


class KafkaMetricsMonitor:
    """
    Monitors Kafka performance metrics
    """
    
    def __init__(self, bootstrap_servers: str, topic: str):
        """
        Initialize Kafka metrics monitor
        
        Args:
            bootstrap_servers: Kafka broker address
            topic: Topic to monitor
        """
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        
        self.lag_history = deque(maxlen=100)
        self.throughput_history = deque(maxlen=100)
        
        self._consumer = None
        self._admin_client = None
        
        logger.info(f"Kafka Monitor initialized for topic: {topic}")
    
    def _get_consumer(self) -> KafkaConsumer:
        """Get or create Kafka consumer for monitoring"""
        if self._consumer is None:
            try:
                self._consumer = KafkaConsumer(
                    self.topic,
                    bootstrap_servers=self.bootstrap_servers,
                    group_id='net-kafka-monitor',
                    auto_offset_reset='latest',
                    enable_auto_commit=False
                )
            except Exception as e:
                logger.error(f"Failed to create Kafka consumer: {e}")
        return self._consumer
    
    def measure_consumer_lag(self) -> int:
        """
        Measure consumer lag (messages behind)
        
        Returns:
            Number of messages in lag
        """
        try:
            consumer = self._get_consumer()
            if consumer is None:
                return 0
            
            # Get current position and end offsets
            partitions = consumer.partitions_for_topic(self.topic)
            if not partitions:
                return 0
            
            total_lag = 0
            for partition in partitions:
                tp = (self.topic, partition)
                
                # Get committed offset
                committed = consumer.committed(tp)
                if committed is None:
                    committed = 0
                
                # Get end offset
                end_offsets = consumer.end_offsets([tp])
                end_offset = end_offsets.get(tp, 0)
                
                lag = end_offset - committed
                total_lag += lag
            
            self.lag_history.append(total_lag)
            return total_lag
            
        except Exception as e:
            logger.warning(f"Failed to measure consumer lag: {e}")
            return 0
    
    def measure_throughput(self, window_seconds: float = 10.0) -> float:
        """
        Estimate throughput based on recent message counts
        
        Args:
            window_seconds: Time window for measurement
        
        Returns:
            Throughput in messages per second
        """
        # This is a simplified version - in production, you'd track actual message counts
        if len(self.throughput_history) > 0:
            return sum(self.throughput_history) / len(self.throughput_history)
        return 0.0
    
    def get_metrics(self) -> Dict:
        """
        Get current Kafka metrics
        
        Returns:
            Dictionary with lag and throughput
        """
        return {
            'lag': self.measure_consumer_lag(),
            'throughput': self.measure_throughput()
        }
    
    def close(self):
        """Close connections"""
        if self._consumer:
            self._consumer.close()
        if self._admin_client:
            self._admin_client.close()


class EnergyMonitor:
    """
    Monitors energy consumption (simplified for demonstration)
    """
    
    def __init__(self):
        """Initialize energy monitor"""
        self.baseline_power = self._get_baseline_power()
        self.energy_history = deque(maxlen=100)
        
    def _get_baseline_power(self) -> float:
        """Get baseline system power consumption"""
        # On Raspberry Pi, you could read from PMIC
        # For demonstration, we estimate from CPU usage
        return 2.0  # Watts baseline
    
    def measure_energy(self) -> float:
        """
        Measure current energy consumption
        
        Returns:
            Energy consumption in Joules per MB (estimated)
        """
        try:
            # Get CPU usage as proxy for energy
            cpu_percent = psutil.cpu_percent(interval=1)
            
            # Estimate power: baseline + (cpu% * max_power)
            max_additional_power = 3.0  # Watts
            current_power = self.baseline_power + (cpu_percent / 100.0) * max_additional_power
            
            # Convert to J/MB (simplified)
            # Assume some throughput and calculate energy per MB
            energy_per_mb = current_power / 10.0  # Rough estimate
            
            self.energy_history.append(energy_per_mb)
            return energy_per_mb
            
        except Exception as e:
            logger.warning(f"Failed to measure energy: {e}")
            return 5.0
    
    def get_metrics(self) -> Dict:
        """
        Get current energy metrics
        
        Returns:
            Dictionary with energy consumption
        """
        return {
            'energy': self.measure_energy()
        }


class TelemetryMonitor:
    """
    Combined telemetry monitor for network, Kafka, and energy metrics
    """
    
    def __init__(self, config: Dict):
        """
        Initialize telemetry monitor
        
        Args:
            config: Configuration with:
                - bootstrap_servers: Kafka broker address
                - topic: Kafka topic to monitor
                - ping_host: Host for network RTT measurement
        """
        self.config = config
        
        # Initialize sub-monitors
        self.network_monitor = NetworkMonitor(
            target_host=config.get('ping_host', '8.8.8.8')
        )
        
        self.kafka_monitor = KafkaMetricsMonitor(
            bootstrap_servers=config.get('bootstrap_servers', 'localhost:9092'),
            topic=config.get('topic', 'iot-data')
        )
        
        self.energy_monitor = EnergyMonitor()
        
        # Background monitoring
        self.running = False
        self.monitor_thread = None
        
        # Latest metrics
        self.latest_metrics = {
            'rtt': 50.0,
            'packet_loss': 0.01,
            'lag': 0,
            'throughput': 0.0,
            'energy': 5.0
        }
        
        logger.info("Telemetry Monitor initialized")
    
    def collect_metrics(self) -> Dict:
        """
        Collect all metrics
        
        Returns:
            Combined metrics dictionary
        """
        metrics = {}
        
        # Network metrics
        network_metrics = self.network_monitor.get_metrics()
        metrics.update(network_metrics)
        
        # Kafka metrics
        kafka_metrics = self.kafka_monitor.get_metrics()
        metrics.update(kafka_metrics)
        
        # Energy metrics
        energy_metrics = self.energy_monitor.get_metrics()
        metrics.update(energy_metrics)
        
        self.latest_metrics = metrics
        return metrics
    
    def start_background_monitoring(self, interval: float = 10.0):
        """
        Start background monitoring thread
        
        Args:
            interval: Monitoring interval in seconds
        """
        if self.running:
            logger.warning("Background monitoring already running")
            return
        
        self.running = True
        
        def monitor_loop():
            while self.running:
                try:
                    self.collect_metrics()
                    logger.debug(f"Collected metrics: {self.latest_metrics}")
                except Exception as e:
                    logger.error(f"Error in monitoring loop: {e}")
                
                time.sleep(interval)
        
        self.monitor_thread = threading.Thread(target=monitor_loop, daemon=True)
        self.monitor_thread.start()
        logger.info(f"Background monitoring started (interval: {interval}s)")
    
    def stop_background_monitoring(self):
        """Stop background monitoring"""
        self.running = False
        if self.monitor_thread:
            self.monitor_thread.join(timeout=5)
        logger.info("Background monitoring stopped")
    
    def get_latest_metrics(self) -> Dict:
        """Get latest collected metrics"""
        return self.latest_metrics.copy()
    
    def close(self):
        """Clean up resources"""
        self.stop_background_monitoring()
        self.kafka_monitor.close()


if __name__ == "__main__":
    # Example usage
    config = {
        'bootstrap_servers': 'localhost:9092',
        'topic': 'iot-data',
        'ping_host': '8.8.8.8'
    }
    
    monitor = TelemetryMonitor(config)
    
    # Collect metrics once
    metrics = monitor.collect_metrics()
    print(f"Metrics: {metrics}")
    
    # Or start background monitoring
    # monitor.start_background_monitoring(interval=5.0)
    # time.sleep(30)
    # monitor.close()
