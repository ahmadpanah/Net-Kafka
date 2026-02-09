"""
Net-BO Agent: Network-Bayesian Optimizer for Kafka Configuration
Implements Online Bayesian Optimization with Gaussian Process surrogate
"""

import numpy as np
from scipy.stats import norm
from scipy.optimize import minimize
from sklearn.gaussian_process import GaussianProcessRegressor
from sklearn.gaussian_process.kernels import Matern, ConstantKernel
import logging
from typing import Dict, Tuple, List
import json

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class NetBOAgent:
    """
    Network-Contextualized Bayesian Optimization Agent
    Optimizes Kafka parameters based on network conditions and workload
    """
    
    def __init__(self, config: Dict):
        """
        Initialize the Bayesian Optimizer
        
        Args:
            config: Configuration dictionary containing:
                - alpha, beta, gamma: Cost function weights
                - kappa: UCB exploration parameter
                - bounds: Parameter bounds for optimization
        """
        self.config = config
        
        # Cost function weights (Eq. 3 in paper)
        self.alpha = config.get('alpha', 0.4)  # Lag weight
        self.beta = config.get('beta', 0.3)    # Energy weight
        self.gamma = config.get('gamma', 0.3)  # Throughput weight
        
        # UCB exploration parameter (Eq. 5)
        self.kappa = config.get('kappa', 2.0)
        
        # Parameter bounds [batch_size, linger_ms, fetch_min, fetch_wait]
        self.bounds = config.get('bounds', {
            'batch_size': (8192, 131072),      # 8KB to 128KB
            'linger_ms': (0, 100),             # 0 to 100ms
            'compression': (0, 3),              # 0=none, 1=gzip, 2=snappy, 3=lz4
            'fetch_min_bytes': (1024, 1048576), # 1KB to 1MB
            'fetch_max_wait_ms': (100, 1000)   # 100ms to 1s
        })
        
        # Initialize Gaussian Process with Matern 5/2 kernel (Section 3.3)
        kernel = ConstantKernel(1.0, (1e-3, 1e3)) * Matern(
            length_scale=1.0,
            length_scale_bounds=(1e-2, 1e2),
            nu=2.5  # Matern 5/2
        )
        
        self.gp = GaussianProcessRegressor(
            kernel=kernel,
            n_restarts_optimizer=10,
            alpha=1e-6,
            normalize_y=True
        )
        
        # Training data
        self.X_observed = []  # [config, state] pairs
        self.y_observed = []  # Cost values
        
        # Normalization constants (updated during training)
        self.L_max = 1000.0  # Max expected lag
        self.E_max = 100.0   # Max expected energy
        self.T_target = 10000.0  # Target throughput
        
        logger.info("Net-BO Agent initialized with α=%.2f, β=%.2f, γ=%.2f, κ=%.2f",
                   self.alpha, self.beta, self.gamma, self.kappa)
    
    def encode_state(self, state: Dict) -> np.ndarray:
        """
        Encode state vector s_t = [λ_msg, μ_size, δ_rtt, ε_loss] (Eq. 1)
        
        Args:
            state: Dictionary with keys:
                - message_rate: Predicted message rate (msg/s)
                - message_size: Average message size (bytes)
                - rtt: Round trip time (ms)
                - packet_loss: Packet loss rate (0-1)
        
        Returns:
            Normalized state vector
        """
        return np.array([
            state['message_rate'] / 10000.0,     # Normalize by typical max
            state['message_size'] / 10000.0,     # Normalize by typical max
            state['rtt'] / 500.0,                # Normalize by typical max RTT
            state['packet_loss']                 # Already in [0, 1]
        ])
    
    def encode_config(self, config: Dict) -> np.ndarray:
        """
        Encode configuration vector x (Eq. 2)
        
        Args:
            config: Dictionary with Kafka parameters
        
        Returns:
            Normalized configuration vector
        """
        bounds = self.bounds
        return np.array([
            (config['batch_size'] - bounds['batch_size'][0]) / 
                (bounds['batch_size'][1] - bounds['batch_size'][0]),
            (config['linger_ms'] - bounds['linger_ms'][0]) / 
                (bounds['linger_ms'][1] - bounds['linger_ms'][0]),
            config['compression'] / 3.0,
            (config['fetch_min_bytes'] - bounds['fetch_min_bytes'][0]) / 
                (bounds['fetch_min_bytes'][1] - bounds['fetch_min_bytes'][0]),
            (config['fetch_max_wait_ms'] - bounds['fetch_max_wait_ms'][0]) / 
                (bounds['fetch_max_wait_ms'][1] - bounds['fetch_max_wait_ms'][0])
        ])
    
    def decode_config(self, x_norm: np.ndarray) -> Dict:
        """
        Decode normalized configuration back to actual values
        
        Args:
            x_norm: Normalized configuration vector
        
        Returns:
            Dictionary with actual Kafka parameters
        """
        bounds = self.bounds
        return {
            'batch_size': int(x_norm[0] * (bounds['batch_size'][1] - bounds['batch_size'][0]) 
                             + bounds['batch_size'][0]),
            'linger_ms': int(x_norm[1] * (bounds['linger_ms'][1] - bounds['linger_ms'][0]) 
                            + bounds['linger_ms'][0]),
            'compression': int(x_norm[2] * 3),
            'fetch_min_bytes': int(x_norm[3] * (bounds['fetch_min_bytes'][1] - bounds['fetch_min_bytes'][0]) 
                                  + bounds['fetch_min_bytes'][0]),
            'fetch_max_wait_ms': int(x_norm[4] * (bounds['fetch_max_wait_ms'][1] - bounds['fetch_max_wait_ms'][0]) 
                                    + bounds['fetch_max_wait_ms'][0])
        }
    
    def compute_cost(self, metrics: Dict) -> float:
        """
        Compute composite cost function C(x, s) (Eq. 3)
        
        Args:
            metrics: Dictionary with:
                - lag: Consumer lag (messages)
                - energy: Energy consumption (J/MB)
                - throughput: Throughput (msg/s)
        
        Returns:
            Normalized cost (lower is better)
        """
        lag_norm = min(metrics['lag'] / self.L_max, 1.0)
        energy_norm = min(metrics['energy'] / self.E_max, 1.0)
        throughput_penalty = max(0, 1 - metrics['throughput'] / self.T_target)
        
        cost = (self.alpha * lag_norm + 
                self.beta * energy_norm + 
                self.gamma * throughput_penalty)
        
        return cost
    
    def update(self, config: Dict, state: Dict, metrics: Dict):
        """
        Update the GP surrogate with new observation
        
        Args:
            config: Configuration used
            state: Network state observed
            metrics: Performance metrics obtained
        """
        # Encode input
        x_config = self.encode_config(config)
        s_state = self.encode_state(state)
        z = np.concatenate([x_config, s_state])  # z = [x; s]
        
        # Compute cost
        cost = self.compute_cost(metrics)
        
        # Store observation
        self.X_observed.append(z)
        self.y_observed.append(cost)
        
        # Retrain GP
        if len(self.X_observed) >= 3:  # Need minimum observations
            X = np.array(self.X_observed)
            y = np.array(self.y_observed)
            self.gp.fit(X, y)
            
            logger.info(f"GP updated with {len(self.X_observed)} observations, "
                       f"latest cost: {cost:.4f}")
    
    def acquisition_ucb(self, x_norm: np.ndarray, state: Dict) -> float:
        """
        Upper Confidence Bound acquisition function (Eq. 5)
        
        Args:
            x_norm: Normalized configuration vector
            state: Current network state
        
        Returns:
            UCB score (higher is better for maximization)
        """
        if len(self.X_observed) < 3:
            # Not enough data, return random exploration
            return np.random.random()
        
        s_state = self.encode_state(state)
        z = np.concatenate([x_norm, s_state])
        
        # GP prediction
        mu, sigma = self.gp.predict(z.reshape(1, -1), return_std=True)
        
        # UCB: μ_t(x, s) + κ * σ_t(x, s)
        # Note: We minimize cost, so return negative for maximization
        ucb = -(mu[0] - self.kappa * sigma[0])
        
        return ucb
    
    def optimize(self, state: Dict, n_iterations: int = 20) -> Dict:
        """
        Find optimal configuration using UCB acquisition function
        
        Args:
            state: Current network state
            n_iterations: Number of random restarts for optimization
        
        Returns:
            Optimal configuration dictionary
        """
        # Define objective for scipy (minimize negative UCB)
        def objective(x_norm):
            return -self.acquisition_ucb(x_norm, state)
        
        # Multi-start optimization
        best_x = None
        best_score = float('inf')
        
        for _ in range(n_iterations):
            # Random initialization
            x0 = np.random.random(5)  # 5 config parameters
            
            # Bounds for normalized space [0, 1]
            bounds = [(0, 1)] * 5
            
            # Optimize
            result = minimize(
                objective,
                x0,
                method='L-BFGS-B',
                bounds=bounds
            )
            
            if result.fun < best_score:
                best_score = result.fun
                best_x = result.x
        
        # Decode to actual config
        optimal_config = self.decode_config(best_x)
        
        logger.info(f"Optimized config: batch_size={optimal_config['batch_size']}, "
                   f"linger_ms={optimal_config['linger_ms']}, "
                   f"compression={optimal_config['compression']}")
        
        return optimal_config
    
    def save_model(self, filepath: str):
        """Save the trained GP model"""
        model_data = {
            'X_observed': [x.tolist() for x in self.X_observed],
            'y_observed': self.y_observed,
            'config': self.config
        }
        with open(filepath, 'w') as f:
            json.dump(model_data, f, indent=2)
        logger.info(f"Model saved to {filepath}")
    
    def load_model(self, filepath: str):
        """Load a trained GP model"""
        with open(filepath, 'r') as f:
            model_data = json.load(f)
        
        self.X_observed = [np.array(x) for x in model_data['X_observed']]
        self.y_observed = model_data['y_observed']
        
        # Retrain GP
        if len(self.X_observed) >= 3:
            X = np.array(self.X_observed)
            y = np.array(self.y_observed)
            self.gp.fit(X, y)
        
        logger.info(f"Model loaded from {filepath} with {len(self.X_observed)} observations")


if __name__ == "__main__":
    # Example usage
    config = {
        'alpha': 0.4,
        'beta': 0.3,
        'gamma': 0.3,
        'kappa': 2.0
    }
    
    agent = NetBOAgent(config)
    
    # Simulate network state
    state = {
        'message_rate': 1000,
        'message_size': 1024,
        'rtt': 50,
        'packet_loss': 0.01
    }
    
    # Get optimal configuration
    optimal_config = agent.optimize(state)
    print(f"Optimal configuration: {optimal_config}")
