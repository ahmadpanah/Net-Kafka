"""
LSTM-based Workload Predictor
Predicts incoming message rate for proactive configuration
"""

import numpy as np
import torch
import torch.nn as nn
from collections import deque
from typing import List, Tuple
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class LSTMPredictor(nn.Module):
    """
    LSTM network for time-series prediction of message rates
    """
    
    def __init__(self, input_size: int = 1, hidden_size: int = 64, 
                 num_layers: int = 2, output_size: int = 1):
        """
        Initialize LSTM predictor
        
        Args:
            input_size: Number of input features
            hidden_size: Number of LSTM hidden units
            num_layers: Number of LSTM layers
            output_size: Number of output predictions
        """
        super(LSTMPredictor, self).__init__()
        
        self.hidden_size = hidden_size
        self.num_layers = num_layers
        
        self.lstm = nn.LSTM(
            input_size=input_size,
            hidden_size=hidden_size,
            num_layers=num_layers,
            batch_first=True,
            dropout=0.2 if num_layers > 1 else 0
        )
        
        self.fc = nn.Linear(hidden_size, output_size)
        
        logger.info(f"LSTM Predictor initialized: {num_layers} layers, "
                   f"{hidden_size} hidden units")
    
    def forward(self, x, hidden=None):
        """
        Forward pass
        
        Args:
            x: Input tensor of shape (batch, seq_len, input_size)
            hidden: Optional hidden state tuple (h, c)
        
        Returns:
            predictions: Output tensor
            hidden: Updated hidden state
        """
        if hidden is None:
            h0 = torch.zeros(self.num_layers, x.size(0), self.hidden_size).to(x.device)
            c0 = torch.zeros(self.num_layers, x.size(0), self.hidden_size).to(x.device)
            hidden = (h0, c0)
        
        # LSTM forward
        out, hidden = self.lstm(x, hidden)
        
        # Take last time step
        out = self.fc(out[:, -1, :])
        
        return out, hidden


class WorkloadPredictor:
    """
    Wrapper class for LSTM-based workload prediction
    Maintains historical data and provides forecasting
    """
    
    def __init__(self, config: dict):
        """
        Initialize workload predictor
        
        Args:
            config: Configuration dictionary with:
                - sequence_length: Length of input sequence
                - prediction_horizon: Steps ahead to predict
                - learning_rate: Learning rate for training
        """
        self.config = config
        self.sequence_length = config.get('sequence_length', 20)
        self.prediction_horizon = config.get('prediction_horizon', 5)
        self.learning_rate = config.get('learning_rate', 0.001)
        
        # Device
        self.device = torch.device('cuda' if torch.cuda.is_available() else 'cpu')
        
        # Initialize model
        self.model = LSTMPredictor(
            input_size=1,
            hidden_size=64,
            num_layers=2,
            output_size=self.prediction_horizon
        ).to(self.device)
        
        # Optimizer and loss
        self.optimizer = torch.optim.Adam(self.model.parameters(), 
                                         lr=self.learning_rate)
        self.criterion = nn.MSELoss()
        
        # Historical data buffer
        self.history = deque(maxlen=1000)
        
        # Normalization stats
        self.mean = 0.0
        self.std = 1.0
        
        logger.info(f"Workload Predictor initialized on {self.device}")
    
    def update_history(self, message_rate: float):
        """
        Add new observation to history
        
        Args:
            message_rate: Current message rate (msg/s)
        """
        self.history.append(message_rate)
        
        # Update normalization stats
        if len(self.history) > 10:
            data = np.array(self.history)
            self.mean = np.mean(data)
            self.std = np.std(data) + 1e-6
    
    def normalize(self, data: np.ndarray) -> np.ndarray:
        """Normalize data using running statistics"""
        return (data - self.mean) / self.std
    
    def denormalize(self, data: np.ndarray) -> np.ndarray:
        """Denormalize predictions"""
        return data * self.std + self.mean
    
    def prepare_sequences(self) -> Tuple[torch.Tensor, torch.Tensor]:
        """
        Prepare training sequences from history
        
        Returns:
            X: Input sequences
            y: Target sequences
        """
        if len(self.history) < self.sequence_length + self.prediction_horizon:
            return None, None
        
        data = np.array(self.history)
        data_norm = self.normalize(data)
        
        X_list, y_list = [], []
        
        for i in range(len(data_norm) - self.sequence_length - self.prediction_horizon):
            X_list.append(data_norm[i:i + self.sequence_length])
            y_list.append(data_norm[i + self.sequence_length:
                                   i + self.sequence_length + self.prediction_horizon])
        
        X = torch.FloatTensor(X_list).unsqueeze(-1).to(self.device)
        y = torch.FloatTensor(y_list).to(self.device)
        
        return X, y
    
    def train_step(self, num_epochs: int = 10):
        """
        Perform training on historical data
        
        Args:
            num_epochs: Number of training epochs
        """
        X, y = self.prepare_sequences()
        
        if X is None:
            logger.warning("Not enough data for training")
            return
        
        self.model.train()
        
        for epoch in range(num_epochs):
            self.optimizer.zero_grad()
            
            predictions, _ = self.model(X)
            loss = self.criterion(predictions, y)
            
            loss.backward()
            self.optimizer.step()
            
            if (epoch + 1) % 5 == 0:
                logger.debug(f"Epoch {epoch+1}/{num_epochs}, Loss: {loss.item():.4f}")
    
    def predict(self, horizon: int = None) -> np.ndarray:
        """
        Predict future message rates
        
        Args:
            horizon: Number of steps to predict (default: prediction_horizon)
        
        Returns:
            Array of predicted message rates
        """
        if horizon is None:
            horizon = self.prediction_horizon
        
        if len(self.history) < self.sequence_length:
            # Not enough data, return current average
            return np.array([np.mean(self.history)] * horizon)
        
        self.model.eval()
        
        # Prepare input sequence
        recent_data = np.array(list(self.history)[-self.sequence_length:])
        recent_norm = self.normalize(recent_data)
        
        X = torch.FloatTensor(recent_norm).unsqueeze(0).unsqueeze(-1).to(self.device)
        
        with torch.no_grad():
            predictions, _ = self.model(X)
            predictions = predictions.cpu().numpy()[0]
        
        # Denormalize
        predictions = self.denormalize(predictions[:horizon])
        
        # Ensure non-negative
        predictions = np.maximum(predictions, 0)
        
        return predictions
    
    def get_predicted_rate(self) -> float:
        """
        Get the next predicted message rate
        
        Returns:
            Predicted message rate for next time step
        """
        predictions = self.predict(horizon=1)
        return float(predictions[0])
    
    def save_model(self, filepath: str):
        """Save the trained model"""
        torch.save({
            'model_state_dict': self.model.state_dict(),
            'optimizer_state_dict': self.optimizer.state_dict(),
            'mean': self.mean,
            'std': self.std,
            'config': self.config
        }, filepath)
        logger.info(f"LSTM model saved to {filepath}")
    
    def load_model(self, filepath: str):
        """Load a trained model"""
        checkpoint = torch.load(filepath, map_location=self.device)
        self.model.load_state_dict(checkpoint['model_state_dict'])
        self.optimizer.load_state_dict(checkpoint['optimizer_state_dict'])
        self.mean = checkpoint['mean']
        self.std = checkpoint['std']
        logger.info(f"LSTM model loaded from {filepath}")


if __name__ == "__main__":
    # Example usage
    config = {
        'sequence_length': 20,
        'prediction_horizon': 5,
        'learning_rate': 0.001
    }
    
    predictor = WorkloadPredictor(config)
    
    # Simulate incoming data
    for i in range(100):
        # Simulate message rate with trend and noise
        rate = 1000 + 200 * np.sin(i / 10) + np.random.randn() * 50
        predictor.update_history(rate)
    
    # Train
    predictor.train_step(num_epochs=20)
    
    # Predict
    predictions = predictor.predict()
    print(f"Predicted message rates: {predictions}")
