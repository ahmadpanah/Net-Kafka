# Net-Kafka: Network-Contextualized Bayesian Optimization for Resilient Stream Processing

[![Python 3.8+](https://img.shields.io/badge/python-3.8+-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

**Official implementation of "Net-Kafka: Network-Contextualized Bayesian Optimization for Resilient Stream Processing in Lossy IoT Environments"**

## 📋 Overview

Net-Kafka is an adaptive auto-tuning framework for Apache Kafka that optimizes configuration parameters in unstable IoT edge environments. Unlike traditional heuristic approaches, Net-Kafka uses **Online Bayesian Optimization** with explicit network awareness to handle the complex trade-offs between throughput, latency, and energy efficiency.

### Key Features

- 🧠 **Network-Aware Optimization**: Explicitly incorporates RTT and packet loss into decision-making
- 🎯 **Bayesian Optimization**: Non-linear global optimization without manual baseline calibration
- ⚡ **LSTM Workload Prediction**: Proactive configuration based on predicted message rates
- 🔋 **Energy Efficiency**: Multi-objective cost function balancing performance and power consumption
- 📊 **MAPE-K Control Loop**: Monitor-Analyze-Plan-Execute architecture for continuous adaptation

### Performance Highlights

Compared to state-of-the-art approaches:

| Metric | vs. Static Config | vs. LSTM-Linear |
|--------|------------------|-----------------|
| **Consumer Lag** | ↓ 77% | ↓ 46% |
| **Latency** | ↓ 60% | ↓ 19% |
| **Throughput** | ↑ 91% | ↑ 12% |
| **Energy Efficiency** | ↓ 49% | ↓ 22% |

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    Net-Kafka Controller                      │
│  ┌──────────────────────────────────────────────────────┐  │
│  │              MAPE-K Control Loop                      │  │
│  │                                                        │  │
│  │  Monitor → Analyze → Plan → Execute → Knowledge      │  │
│  │     ↓         ↓        ↓        ↓          ↓          │  │
│  │  Telemetry  LSTM    Net-BO   Config    GP Update     │  │
│  │   Monitor  Predictor Agent   Apply                   │  │
│  └──────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────┘
           ↓ Network Metrics              ↑ Optimal Config
           ↓ (RTT, Loss)                  │
┌──────────────────────────────┐  ┌──────────────────────────┐
│      IoT Edge Layer          │  │   Cloud Processing       │
│  ┌────────────────────────┐  │  │  ┌──────────────────┐   │
│  │  Kafka Producer        │──┼──┼→ │  Kafka Broker    │   │
│  │  (Raspberry Pi)        │  │  │  │                  │   │
│  └────────────────────────┘  │  │  └──────────────────┘   │
│                              │  │           ↓              │
│  Sensors → Gateway           │  │  ┌──────────────────┐   │
│                              │  │  │  Kafka Consumer  │   │
│                              │  │  └──────────────────┘   │
└──────────────────────────────┘  └──────────────────────────┘
```

## 🚀 Quick Start

### Prerequisites

- Python 3.8 or higher
- Apache Kafka 3.x (or use Docker Compose)
- Linux OS (for network emulation features)

### Installation

1. **Clone the repository**

```bash
git clone https://github.com/ahmadpanah/net-kafka.git
cd net-kafka
```

2. **Install Python dependencies**

```bash
pip install -r requirements.txt
```

3. **Start Kafka using Docker Compose**

```bash
docker-compose up -d
```

This will start:
- Zookeeper (port 2181)
- Kafka Broker (port 9092)
- Prometheus (port 9090)
- Grafana (port 3000)

4. **Create necessary directories**

```bash
mkdir -p logs models results
```

### Basic Usage

1. **Configure Net-Kafka**

Edit `config/net_kafka_config.yaml` to customize:
- Kafka connection settings
- Optimization parameters (α, β, γ weights)
- Control loop intervals

2. **Run the Net-Kafka Controller**

```bash
python net_kafka_controller.py --config config/net_kafka_config.yaml
```

3. **Generate IoT workload (in another terminal)**

```bash
# Periodic monitoring pattern
python iot_data_generator.py --pattern periodic --rate 100

# Burst events pattern
python iot_data_generator.py --pattern burst --rate 2000

# Heterogeneous mix (Poisson arrivals)
python iot_data_generator.py --pattern heterogeneous --rate 100

# Variable load (sine wave)
python iot_data_generator.py --pattern variable
```

## 🧪 Running Experiments

### Network Emulation

Simulate different network conditions (requires sudo):

```bash
# Apply stable Wi-Fi profile
sudo python network_emulator.py --interface eth0 --profile net-a

# Apply congested 4G LTE
sudo python network_emulator.py --interface eth0 --profile net-b

# Apply weak LoRa/3G edge
sudo python network_emulator.py --interface eth0 --profile net-c

# Custom network conditions
sudo python network_emulator.py --interface eth0 \
    --bandwidth 5mbit --latency 100ms --jitter 20ms --loss 3%

# Clear network emulation
sudo python network_emulator.py --profile clear
```

### Network Profiles

| Profile | Scenario | Bandwidth | RTT | Packet Loss |
|---------|----------|-----------|-----|-------------|
| **Net-A** | Stable Industrial Wi-Fi | 50 Mbps | 20ms ± 2ms | 0.01% |
| **Net-B** | Congested 4G LTE | 10 Mbps | 80ms ± 30ms | 1.5% |
| **Net-C** | Weak LoRa/3G Edge | 2 Mbps | 300ms ± 100ms | 5.0% |

### Evaluation

Run complete evaluation experiments:

```bash
python evaluate.py --config config/net_kafka_config.yaml --output results/
```

This generates:
- Performance comparison plots
- Network resilience analysis
- Experimental report (JSON)

## 📊 Components

### 1. Net-BO Agent (`net_bo_agent.py`)

Bayesian Optimization engine that:
- Models configuration space as Gaussian Process
- Uses Matérn 5/2 kernel for non-linear optimization
- Implements UCB acquisition function for exploration-exploitation
- Handles network context in state space

**Key Methods:**
```python
agent = NetBOAgent(config)
optimal_config = agent.optimize(state)  # Find optimal config
agent.update(config, state, metrics)     # Update GP with observation
```

### 2. LSTM Predictor (`lstm_predictor.py`)

Workload forecasting module:
- 2-layer LSTM network for time-series prediction
- Predicts future message rates
- Enables proactive configuration

**Key Methods:**
```python
predictor = WorkloadPredictor(config)
predictor.update_history(message_rate)
predicted_rate = predictor.get_predicted_rate()
```

### 3. Telemetry Monitor (`telemetry_monitor.py`)

Comprehensive monitoring system:
- **Network Monitor**: RTT and packet loss measurement
- **Kafka Monitor**: Consumer lag and throughput tracking
- **Energy Monitor**: Power consumption estimation

**Key Methods:**
```python
monitor = TelemetryMonitor(config)
metrics = monitor.collect_metrics()  # Returns dict with all metrics
```

### 4. IoT Data Generator (`iot_data_generator.py`)

Synthetic workload generator supporting:
- **Periodic Monitoring**: Constant low-rate streams
- **Burst Events**: Sudden spikes (alarms, aggregates)
- **Heterogeneous Mix**: Poisson arrivals with varying sizes
- **Variable Load**: Diurnal patterns (sine wave)

## ⚙️ Configuration

### Cost Function Weights (Equation 3)

```yaml
optimizer:
  alpha: 0.4   # Lag weight
  beta: 0.3    # Energy weight
  gamma: 0.3   # Throughput weight
```

Adjust for different priorities:
- **Low-Latency Mode**: `alpha=0.6, beta=0.2, gamma=0.2`
- **Green Computing Mode**: `alpha=0.2, beta=0.6, gamma=0.2`
- **High-Throughput Mode**: `alpha=0.2, beta=0.2, gamma=0.6`

### Parameter Bounds

```yaml
optimizer:
  bounds:
    batch_size: [8192, 131072]        # 8KB to 128KB
    linger_ms: [0, 100]               # 0 to 100ms
    compression: [0, 3]               # none, gzip, snappy, lz4
    fetch_min_bytes: [1024, 1048576]  # 1KB to 1MB
    fetch_max_wait_ms: [100, 1000]    # 100ms to 1s
```

## 📈 Monitoring & Visualization

### Prometheus Metrics

Net-Kafka exports metrics to Prometheus:
- `kafka_consumer_lag`
- `kafka_throughput_rate`
- `network_rtt_ms`
- `network_packet_loss_rate`
- `energy_consumption_joules`

### Grafana Dashboard

Access at `http://localhost:3000` (default credentials: admin/admin)

Pre-configured dashboards show:
- Real-time throughput and latency
- Consumer lag trends
- Network conditions
- Configuration changes over time


## 🧩 Advanced Usage

### Custom Optimization Objectives

Implement custom cost functions:

```python
from net_bo_agent import NetBOAgent

class CustomNetBO(NetBOAgent):
    def compute_cost(self, metrics):
        # Your custom objective
        return custom_cost_function(metrics)

agent = CustomNetBO(config)
```

### Integration with Existing Systems

```python
from net_kafka_controller import NetKafkaController

controller = NetKafkaController('config.yaml')

# Run single iteration
controller.control_loop_iteration()

# Or integrate into your own loop
while True:
    metrics = controller.monitor()
    state = controller.analyze(metrics)
    config = controller.plan(state)
    controller.execute(config)
```

## 🐛 Troubleshooting

### Issue: Kafka connection errors

**Solution**: Ensure Kafka is running and accessible:
```bash
docker-compose ps
nc -zv localhost 9092
```

### Issue: Network emulation not working

**Solution**: Ensure you have root privileges and tc/netem installed:
```bash
sudo apt-get install iproute2
sudo python network_emulator.py --show
```

### Issue: LSTM training warnings

**Solution**: Ensure sufficient historical data:
```python
# Need at least 30 data points for training
if len(predictor.history) < 30:
    print("Collecting more data...")
```


## 🤝 Contributing

Contributions are welcome! Please:

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.


## 📧 Contact

**Seyed Hossein Ahmadpanah**  
Department of Computer Engineering  
Islamic Azad University, Tehran, Iran  
Email: h.ahmadpanah@iau.ac.ir

## 🗺️ Roadmap

- [ ] Multi-topic optimization support
- [ ] Federated learning across edge devices
- [ ] Integration with Kubernetes HPA
- [ ] Real-time visualization dashboard
- [ ] Support for additional streaming platforms (Pulsar, Flink)
- [ ] Cloud deployment templates (AWS, Azure, GCP)

---

**Star ⭐ this repository if you find it useful!**
