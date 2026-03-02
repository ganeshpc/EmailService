#!/bin/bash

# Kafka Local Setup Script
# This script downloads and starts Kafka locally for development

set -e

KAFKA_VERSION="3.6.1"
SCALA_VERSION="2.13"
KAFKA_DIR="kafka_${SCALA_VERSION}-${KAFKA_VERSION}"
KAFKA_URL="https://downloads.apache.org/kafka/${KAFKA_VERSION}/${KAFKA_DIR}.tgz"
BASE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
KAFKA_HOME="${BASE_DIR}/kafka-setup/${KAFKA_DIR}"
LOG_DIR="${BASE_DIR}/kafka-setup/logs"
DATA_DIR="${BASE_DIR}/kafka-setup/data"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

log_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

log_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Download Kafka if not exists
download_kafka() {
    if [ ! -d "${KAFKA_HOME}" ]; then
        log_info "Downloading Kafka ${KAFKA_VERSION}..."
        cd "${BASE_DIR}/kafka-setup"
        
        if command -v wget &> /dev/null; then
            wget -q "${KAFKA_URL}" -O kafka.tgz
        elif command -v curl &> /dev/null; then
            curl -sL "${KAFKA_URL}" -o kafka.tgz
        else
            log_error "Neither wget nor curl is installed. Please install one of them."
            exit 1
        fi
        
        log_info "Extracting Kafka..."
        tar -xzf kafka.tgz
        rm kafka.tgz
        log_info "Kafka downloaded and extracted."
    else
        log_info "Kafka already exists at ${KAFKA_HOME}"
    fi
}

# Create necessary directories
create_directories() {
    mkdir -p "${LOG_DIR}"
    mkdir -p "${DATA_DIR}/kafka-logs"
    mkdir -p "${DATA_DIR}/zookeeper"
}

# Configure Kafka
configure_kafka() {
    log_info "Configuring Kafka..."
    
    # Update server.properties
    cat > "${KAFKA_HOME}/config/server.properties" << EOF
# Kafka Server Configuration
broker.id=0
listeners=PLAINTEXT://localhost:9092
advertised.listeners=PLAINTEXT://localhost:9092
num.network.threads=3
num.io.threads=8
socket.send.buffer.bytes=102400
socket.receive.buffer.bytes=102400
socket.request.max.bytes=104857600

# Log configuration
log.dirs=${DATA_DIR}/kafka-logs
num.partitions=1
num.recovery.threads.per.data.dir=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1

# Retention policy
log.retention.hours=168
log.segment.bytes=1073741824
log.retention.check.interval.ms=300000

# Zookeeper connection
zookeeper.connect=localhost:2181
zookeeper.connection.timeout.ms=18000

# Group coordinator settings
group.initial.rebalance.delay.ms=0

# Auto create topics
auto.create.topics.enable=true
EOF

    # Update zookeeper.properties
    cat > "${KAFKA_HOME}/config/zookeeper.properties" << EOF
# Zookeeper Configuration
dataDir=${DATA_DIR}/zookeeper
clientPort=2181
maxClientCnxns=0
admin.enableServer=false
tickTime=2000
initLimit=10
syncLimit=5
EOF

    log_info "Kafka configuration updated."
}

# Start Zookeeper
start_zookeeper() {
    log_info "Starting Zookeeper..."
    nohup "${KAFKA_HOME}/bin/zookeeper-server-start.sh" "${KAFKA_HOME}/config/zookeeper.properties" > "${LOG_DIR}/zookeeper.log" 2>&1 &
    echo $! > "${LOG_DIR}/zookeeper.pid"
    log_info "Zookeeper started (PID: $(cat ${LOG_DIR}/zookeeper.pid))"
    
    # Wait for Zookeeper to be ready
    log_info "Waiting for Zookeeper to be ready..."
    for i in {1..30}; do
        if nc -z localhost 2181 2>/dev/null; then
            log_info "Zookeeper is ready!"
            return 0
        fi
        sleep 1
    done
    log_error "Zookeeper failed to start within 30 seconds"
    exit 1
}

# Start Kafka
start_kafka() {
    log_info "Starting Kafka..."
    nohup "${KAFKA_HOME}/bin/kafka-server-start.sh" "${KAFKA_HOME}/config/server.properties" > "${LOG_DIR}/kafka.log" 2>&1 &
    echo $! > "${LOG_DIR}/kafka.pid"
    log_info "Kafka started (PID: $(cat ${LOG_DIR}/kafka.pid))"
    
    # Wait for Kafka to be ready
    log_info "Waiting for Kafka to be ready..."
    for i in {1..30}; do
        if nc -z localhost 9092 2>/dev/null; then
            log_info "Kafka is ready!"
            return 0
        fi
        sleep 1
    done
    log_error "Kafka failed to start within 30 seconds"
    exit 1
}

# Create required topics
create_topics() {
    log_info "Creating required Kafka topics..."
    
    # Create email-notification-events topic
    "${KAFKA_HOME}/bin/kafka-topics.sh" --create \
        --bootstrap-server localhost:9092 \
        --replication-factor 1 \
        --partitions 3 \
        --topic email-notification-events 2>/dev/null || log_warn "Topic email-notification-events may already exist"
    
    # Create DLQ topic for failed emails
    "${KAFKA_HOME}/bin/kafka-topics.sh" --create \
        --bootstrap-server localhost:9092 \
        --replication-factor 1 \
        --partitions 1 \
        --topic email-notification-events-dlq 2>/dev/null || log_warn "Topic email-notification-events-dlq may already exist"
    
    log_info "Topics created successfully."
    
    # List all topics
    log_info "Available topics:"
    "${KAFKA_HOME}/bin/kafka-topics.sh" --list --bootstrap-server localhost:9092
}

# Main execution
main() {
    log_info "Starting Kafka local setup..."
    
    download_kafka
    create_directories
    configure_kafka
    start_zookeeper
    sleep 3
    start_kafka
    sleep 2
    create_topics
    
    log_info "================================================"
    log_info "Kafka is running!"
    log_info "Bootstrap Server: localhost:9092"
    log_info "Zookeeper: localhost:2181"
    log_info "Log files: ${LOG_DIR}"
    log_info "================================================"
    log_info "To stop Kafka, run: ./kafka-setup/scripts/stop-kafka.sh"
}

main "$@"
