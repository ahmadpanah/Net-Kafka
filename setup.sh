#!/bin/bash

# Net-Kafka Setup Script
# Automates the installation and setup process

set -e

echo "=========================================="
echo "Net-Kafka Setup Script"
echo "=========================================="
echo ""

# Color codes
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Check Python version
echo -e "${YELLOW}Checking Python version...${NC}"
python_version=$(python3 --version 2>&1 | awk '{print $2}')
required_version="3.8"

if [ "$(printf '%s\n' "$required_version" "$python_version" | sort -V | head -n1)" = "$required_version" ]; then 
    echo -e "${GREEN}✓ Python $python_version detected${NC}"
else
    echo -e "${RED}✗ Python 3.8+ required, found $python_version${NC}"
    exit 1
fi

# Create virtual environment
echo -e "\n${YELLOW}Creating virtual environment...${NC}"
if [ ! -d "venv" ]; then
    python3 -m venv venv
    echo -e "${GREEN}✓ Virtual environment created${NC}"
else
    echo -e "${GREEN}✓ Virtual environment already exists${NC}"
fi

# Activate virtual environment
echo -e "\n${YELLOW}Activating virtual environment...${NC}"
source venv/bin/activate

# Install dependencies
echo -e "\n${YELLOW}Installing Python dependencies...${NC}"
pip install --upgrade pip
pip install -r requirements.txt
echo -e "${GREEN}✓ Dependencies installed${NC}"

# Create necessary directories
echo -e "\n${YELLOW}Creating directory structure...${NC}"
mkdir -p logs
mkdir -p models
mkdir -p results
mkdir -p config
mkdir -p monitoring
echo -e "${GREEN}✓ Directories created${NC}"

# Check Docker
echo -e "\n${YELLOW}Checking Docker installation...${NC}"
if command -v docker &> /dev/null; then
    echo -e "${GREEN}✓ Docker is installed${NC}"
    
    # Check if Docker daemon is running
    if docker ps &> /dev/null; then
        echo -e "${GREEN}✓ Docker daemon is running${NC}"
    else
        echo -e "${YELLOW}⚠ Docker daemon is not running. Please start Docker.${NC}"
    fi
else
    echo -e "${YELLOW}⚠ Docker not found. Install Docker to use docker-compose setup.${NC}"
fi

# Check Docker Compose
if command -v docker-compose &> /dev/null; then
    echo -e "${GREEN}✓ Docker Compose is installed${NC}"
else
    echo -e "${YELLOW}⚠ Docker Compose not found.${NC}"
fi

# Setup Kafka (optional)
echo -e "\n${YELLOW}Do you want to start Kafka using Docker Compose? (y/n)${NC}"
read -r response
if [[ "$response" =~ ^[Yy]$ ]]; then
    echo -e "${YELLOW}Starting Kafka cluster...${NC}"
    docker-compose up -d
    echo -e "${GREEN}✓ Kafka cluster starting...${NC}"
    echo -e "${YELLOW}Waiting for Kafka to be ready (30s)...${NC}"
    sleep 30
    
    # Create topic
    echo -e "${YELLOW}Creating iot-data topic...${NC}"
    docker exec net-kafka-broker kafka-topics \
        --create \
        --if-not-exists \
        --topic iot-data \
        --bootstrap-server localhost:9092 \
        --partitions 3 \
        --replication-factor 1 2>/dev/null || true
    echo -e "${GREEN}✓ Topic created${NC}"
fi

# Create Prometheus config if not exists
if [ ! -f "monitoring/prometheus.yml" ]; then
    echo -e "\n${YELLOW}Creating Prometheus configuration...${NC}"
    cat > monitoring/prometheus.yml <<EOF
global:
  scrape_interval: 15s
  evaluation_interval: 15s

scrape_configs:
  - job_name: 'net-kafka'
    static_configs:
      - targets: ['host.docker.internal:9091']
  
  - job_name: 'kafka'
    static_configs:
      - targets: ['kafka:9101']
EOF
    echo -e "${GREEN}✓ Prometheus config created${NC}"
fi

# Final summary
echo -e "\n=========================================="
echo -e "${GREEN}Setup Complete!${NC}"
echo -e "==========================================="
echo -e "\nNext steps:"
echo -e "1. Activate virtual environment: ${YELLOW}source venv/bin/activate${NC}"
echo -e "2. Edit configuration: ${YELLOW}vim config/net_kafka_config.yaml${NC}"
echo -e "3. Run Net-Kafka: ${YELLOW}python net_kafka_controller.py${NC}"
echo -e "4. Generate workload: ${YELLOW}python iot_data_generator.py --pattern heterogeneous${NC}"
echo -e "\nMonitoring:"
echo -e "- Prometheus: ${YELLOW}http://localhost:9090${NC}"
echo -e "- Grafana: ${YELLOW}http://localhost:3000${NC} (admin/admin)"
echo -e "\n=========================================="
