#!/usr/bin/env python3
"""
Quick Start Example for Net-Kafka
Demonstrates basic usage without requiring full Kafka setup
"""

import time
import numpy as np
from net_bo_agent import NetBOAgent
from lstm_predictor import WorkloadPredictor


def simulate_network_conditions():
    """Simulate changing network conditions"""
    scenarios = [
        {'name': 'Stable Wi-Fi', 'rtt': 20, 'loss': 0.001},
        {'name': '4G LTE', 'rtt': 80, 'loss': 0.015},
        {'name': 'Weak 3G', 'rtt': 300, 'loss': 0.05},
    ]
    return scenarios[np.random.randint(0, len(scenarios))]


def main():
    print("="*70)
    print("Net-Kafka Quick Start Example")
    print("="*70)
    print("\nThis example demonstrates Net-Kafka's core functionality")
    print("without requiring a full Kafka deployment.\n")
    
    # Initialize components
    print("1. Initializing Bayesian Optimizer...")
    optimizer_config = {
        'alpha': 0.4,  # Lag weight
        'beta': 0.3,   # Energy weight
        'gamma': 0.3,  # Throughput weight
        'kappa': 2.0   # UCB exploration
    }
    agent = NetBOAgent(optimizer_config)
    print("   ✓ Bayesian Optimizer ready")
    
    print("\n2. Initializing LSTM Workload Predictor...")
    predictor_config = {
        'sequence_length': 20,
        'prediction_horizon': 5,
        'learning_rate': 0.001
    }
    predictor = WorkloadPredictor(predictor_config)
    print("   ✓ LSTM Predictor ready")
    
    # Simulate workload history
    print("\n3. Building workload history...")
    for i in range(50):
        # Simulate varying message rate
        rate = 1000 + 300 * np.sin(i / 10) + np.random.randn() * 50
        predictor.update_history(max(0, rate))
    print(f"   ✓ Collected {len(predictor.history)} historical data points")
    
    # Train predictor
    print("\n4. Training LSTM predictor...")
    predictor.train_step(num_epochs=20)
    print("   ✓ Training complete")
    
    # Run optimization loop
    print("\n5. Running adaptive optimization loop...")
    print("-"*70)
    
    for iteration in range(5):
        print(f"\nIteration {iteration + 1}:")
        
        # Simulate current workload
        current_rate = max(0, 1000 + 300 * np.sin((50 + iteration) / 10) + 
                          np.random.randn() * 50)
        predictor.update_history(current_rate)
        
        # Get prediction
        predicted_rate = predictor.get_predicted_rate()
        
        # Simulate network conditions
        network = simulate_network_conditions()
        
        # Build state
        state = {
            'message_rate': predicted_rate,
            'message_size': 1024,
            'rtt': network['rtt'],
            'packet_loss': network['loss']
        }
        
        print(f"  Network: {network['name']}")
        print(f"  - RTT: {network['rtt']}ms, Loss: {network['loss']*100:.2f}%")
        print(f"  Workload:")
        print(f"  - Current: {current_rate:.1f} msg/s")
        print(f"  - Predicted: {predicted_rate:.1f} msg/s")
        
        # Optimize configuration
        optimal_config = agent.optimize(state, n_iterations=10)
        
        print(f"  Optimal Configuration:")
        print(f"  - batch.size: {optimal_config['batch_size']} bytes")
        print(f"  - linger.ms: {optimal_config['linger_ms']} ms")
        print(f"  - compression: {['none', 'gzip', 'snappy', 'lz4'][optimal_config['compression']]}")
        print(f"  - fetch.min.bytes: {optimal_config['fetch_min_bytes']} bytes")
        print(f"  - fetch.max.wait.ms: {optimal_config['fetch_max_wait_ms']} ms")
        
        # Simulate performance metrics
        # In high-loss networks, smaller batches reduce retransmission overhead
        lag = max(10, 100 - (100 - network['rtt']) * 0.5)
        energy = 5 + network['loss'] * 100
        throughput = predicted_rate * (1 - network['loss'])
        
        metrics = {
            'lag': lag + np.random.randn() * 5,
            'energy': energy + np.random.randn() * 1,
            'throughput': throughput
        }
        
        # Update agent with observation
        agent.update(optimal_config, state, metrics)
        
        print(f"  Performance:")
        print(f"  - Consumer Lag: {metrics['lag']:.1f} messages")
        print(f"  - Energy: {metrics['energy']:.2f} J/MB")
        print(f"  - Throughput: {metrics['throughput']:.1f} msg/s")
        
        time.sleep(1)
    
    print("\n" + "-"*70)
    print("\n6. Optimization Summary:")
    print(f"   Total observations: {len(agent.X_observed)}")
    print(f"   GP model trained with {len(agent.X_observed)} data points")
    print(f"   ✓ Net-Kafka successfully adapted to changing conditions!")
    
    # Save models
    print("\n7. Saving models...")
    agent.save_model('models/example_net_bo_agent.json')
    predictor.save_model('models/example_lstm_predictor.pth')
    print("   ✓ Models saved to models/")
    
    print("\n" + "="*70)
    print("Example Complete!")
    print("="*70)
    print("\nKey Takeaways:")
    print("• Net-Kafka adapts configurations based on network conditions")
    print("• LSTM predicts future workload for proactive tuning")
    print("• Bayesian Optimization finds optimal configs without manual tuning")
    print("• Multi-objective cost balances latency, energy, and throughput")
    print("\nNext Steps:")
    print("• Run with real Kafka: python net_kafka_controller.py")
    print("• Generate workload: python iot_data_generator.py")
    print("• View full README: cat README.md")
    print("="*70)


if __name__ == "__main__":
    main()
