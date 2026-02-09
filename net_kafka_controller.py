"""
Net-Kafka Main Controller
Integrates LSTM predictor, Bayesian optimizer, and telemetry monitoring
Implements the MAPE-K (Monitor-Analyze-Plan-Execute) control loop
"""

import time
import yaml
import argparse
from typing import Dict
import logging
from kafka import KafkaProducer, KafkaConsumer, KafkaAdminClient
from kafka.admin import NewTopic

from net_bo_agent import NetBOAgent
from lstm_predictor import WorkloadPredictor
from telemetry_monitor import TelemetryMonitor

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class NetKafkaController:
    """
    Main controller implementing the Net-Kafka framework
    Follows MAPE-K control loop: Monitor-Analyze-Plan-Execute
    """
    
    def __init__(self, config_file: str):
        """
        Initialize Net-Kafka controller
        
        Args:
            config_file: Path to YAML configuration file
        """
        # Load configuration
        with open(config_file, 'r') as f:
            self.config = yaml.safe_load(f)
        
        logger.info("=" * 60)
        logger.info("Net-Kafka: Network-Contextualized Bayesian Optimization")
        logger.info("=" * 60)
        
        # Initialize components
        self._init_components()
        
        # Control loop state
        self.running = False
        self.iteration = 0
        
        # Current configuration
        self.current_config = self._get_default_config()
        
        logger.info("Net-Kafka Controller initialized successfully")
    
    def _init_components(self):
        """Initialize all system components"""
        
        # 1. Telemetry Monitor (Monitor phase)
        logger.info("Initializing Telemetry Monitor...")
        self.telemetry = TelemetryMonitor(self.config['telemetry'])
        
        # 2. LSTM Predictor (Analyze phase)
        logger.info("Initializing LSTM Workload Predictor...")
        self.predictor = WorkloadPredictor(self.config['lstm'])
        
        # 3. Bayesian Optimizer (Plan phase)
        logger.info("Initializing Net-BO Agent...")
        self.optimizer = NetBOAgent(self.config['optimizer'])
        
        # 4. Kafka connections (Execute phase)
        logger.info("Initializing Kafka connections...")
        self._init_kafka()
    
    def _init_kafka(self):
        """Initialize Kafka admin client"""
        try:
            self.admin_client = KafkaAdminClient(
                bootstrap_servers=self.config['kafka']['bootstrap_servers'],
                client_id='net-kafka-controller'
            )
            logger.info(f"Connected to Kafka: {self.config['kafka']['bootstrap_servers']}")
        except Exception as e:
            logger.error(f"Failed to connect to Kafka: {e}")
            self.admin_client = None
    
    def _get_default_config(self) -> Dict:
        """Get default Kafka configuration"""
        return {
            'batch_size': 16384,      # 16 KB
            'linger_ms': 0,
            'compression': 0,          # none
            'fetch_min_bytes': 1024,   # 1 KB
            'fetch_max_wait_ms': 500
        }
    
    def _apply_config(self, config: Dict):
        """
        Apply configuration to Kafka producer/consumer
        
        Args:
            config: Configuration dictionary
        """
        logger.info(f"Applying configuration: {config}")
        
        # In a real implementation, this would:
        # 1. Update producer configuration dynamically
        # 2. Update consumer configuration
        # 3. Restart connections if necessary
        
        # For this implementation, we'll store it for simulation
        self.current_config = config
        
        # Log the changes
        logger.info(f"  batch.size: {config['batch_size']} bytes")
        logger.info(f"  linger.ms: {config['linger_ms']} ms")
        logger.info(f"  compression.type: {['none', 'gzip', 'snappy', 'lz4'][config['compression']]}")
        logger.info(f"  fetch.min.bytes: {config['fetch_min_bytes']} bytes")
        logger.info(f"  fetch.max.wait.ms: {config['fetch_max_wait_ms']} ms")
    
    def monitor(self) -> Dict:
        """
        MONITOR phase: Collect telemetry data
        
        Returns:
            Dictionary with all monitoring metrics
        """
        logger.debug("MONITOR: Collecting telemetry...")
        
        # Collect network and system metrics
        metrics = self.telemetry.collect_metrics()
        
        # Update predictor with current message rate
        # In real deployment, this would come from actual Kafka metrics
        current_rate = metrics.get('throughput', 100)
        self.predictor.update_history(current_rate)
        
        logger.debug(f"  RTT: {metrics['rtt']:.1f}ms, "
                    f"Loss: {metrics['packet_loss']:.3f}, "
                    f"Lag: {metrics['lag']}")
        
        return metrics
    
    def analyze(self, metrics: Dict) -> Dict:
        """
        ANALYZE phase: Predict workload and assess state
        
        Args:
            metrics: Current metrics from monitoring
        
        Returns:
            State dictionary with predictions
        """
        logger.debug("ANALYZE: Predicting workload...")
        
        # Get LSTM prediction
        predicted_rate = self.predictor.get_predicted_rate()
        
        # Construct state vector (Eq. 1 in paper)
        state = {
            'message_rate': predicted_rate,
            'message_size': self.config['workload'].get('avg_message_size', 1024),
            'rtt': metrics['rtt'],
            'packet_loss': metrics['packet_loss']
        }
        
        logger.debug(f"  Predicted rate: {predicted_rate:.1f} msg/s")
        
        return state
    
    def plan(self, state: Dict) -> Dict:
        """
        PLAN phase: Optimize configuration using Bayesian Optimization
        
        Args:
            state: Current/predicted state
        
        Returns:
            Optimal configuration
        """
        logger.debug("PLAN: Optimizing configuration...")
        
        # Use Bayesian Optimizer to find optimal config
        optimal_config = self.optimizer.optimize(state)
        
        logger.debug(f"  Optimal batch_size: {optimal_config['batch_size']}")
        
        return optimal_config
    
    def execute(self, config: Dict):
        """
        EXECUTE phase: Apply the planned configuration
        
        Args:
            config: Configuration to apply
        """
        logger.debug("EXECUTE: Applying configuration...")
        
        self._apply_config(config)
    
    def knowledge_update(self, config: Dict, state: Dict, metrics: Dict):
        """
        KNOWLEDGE UPDATE: Update ML models with observed performance
        
        Args:
            config: Configuration that was applied
            state: State under which it was applied
            metrics: Observed performance metrics
        """
        logger.debug("KNOWLEDGE: Updating models...")
        
        # Update Bayesian Optimizer with observation
        self.optimizer.update(config, state, metrics)
        
        # Periodically retrain LSTM
        if self.iteration % 10 == 0 and len(self.predictor.history) >= 30:
            logger.info("Retraining LSTM predictor...")
            self.predictor.train_step(num_epochs=10)
    
    def control_loop_iteration(self):
        """
        Execute one iteration of the MAPE-K control loop
        """
        self.iteration += 1
        logger.info(f"\n{'='*60}")
        logger.info(f"Control Loop Iteration {self.iteration}")
        logger.info(f"{'='*60}")
        
        try:
            # MONITOR
            metrics = self.monitor()
            
            # ANALYZE
            state = self.analyze(metrics)
            
            # PLAN
            optimal_config = self.plan(state)
            
            # EXECUTE
            self.execute(optimal_config)
            
            # Wait for configuration to take effect
            time.sleep(self.config['control_loop']['observation_window'])
            
            # Collect performance metrics under new config
            new_metrics = self.monitor()
            
            # KNOWLEDGE UPDATE
            self.knowledge_update(optimal_config, state, new_metrics)
            
            # Log summary
            logger.info(f"Iteration {self.iteration} Summary:")
            logger.info(f"  Config: batch={optimal_config['batch_size']}B, "
                       f"linger={optimal_config['linger_ms']}ms")
            logger.info(f"  Performance: lag={new_metrics['lag']}, "
                       f"throughput={new_metrics['throughput']:.1f} msg/s")
            logger.info(f"  Network: RTT={state['rtt']:.1f}ms, "
                       f"Loss={state['packet_loss']:.3f}")
            
        except Exception as e:
            logger.error(f"Error in control loop iteration: {e}", exc_info=True)
    
    def run(self):
        """
        Run the main control loop
        """
        logger.info("Starting Net-Kafka control loop...")
        logger.info(f"Control interval: {self.config['control_loop']['interval']}s")
        
        self.running = True
        
        # Start background telemetry monitoring
        self.telemetry.start_background_monitoring(
            interval=self.config['telemetry'].get('monitor_interval', 5)
        )
        
        try:
            while self.running:
                # Execute one control loop iteration
                self.control_loop_iteration()
                
                # Wait for next iteration
                time.sleep(self.config['control_loop']['interval'])
                
        except KeyboardInterrupt:
            logger.info("\nReceived interrupt signal, shutting down...")
        finally:
            self.shutdown()
    
    def shutdown(self):
        """Clean shutdown of all components"""
        logger.info("Shutting down Net-Kafka controller...")
        
        self.running = False
        
        # Stop telemetry monitoring
        if hasattr(self, 'telemetry'):
            self.telemetry.close()
        
        # Save models
        if hasattr(self, 'optimizer'):
            self.optimizer.save_model('models/net_bo_agent.json')
        
        if hasattr(self, 'predictor'):
            self.predictor.save_model('models/lstm_predictor.pth')
        
        # Close Kafka connections
        if hasattr(self, 'admin_client') and self.admin_client:
            self.admin_client.close()
        
        logger.info("Shutdown complete")


def main():
    """Main entry point"""
    parser = argparse.ArgumentParser(
        description='Net-Kafka: Network-Contextualized Bayesian Optimization for Kafka'
    )
    parser.add_argument(
        '--config',
        type=str,
        default='config/net_kafka_config.yaml',
        help='Path to configuration file'
    )
    
    args = parser.parse_args()
    
    # Create controller and run
    controller = NetKafkaController(args.config)
    controller.run()


if __name__ == "__main__":
    main()
