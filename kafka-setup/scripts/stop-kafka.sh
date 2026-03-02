#!/bin/bash

# Kafka Stop Script

set -e

BASE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
LOG_DIR="${BASE_DIR}/kafka-setup/logs"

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

stop_kafka() {
    if [ -f "${LOG_DIR}/kafka.pid" ]; then
        PID=$(cat "${LOG_DIR}/kafka.pid")
        log_info "Stopping Kafka (PID: ${PID})..."
        kill "${PID}" 2>/dev/null || log_warn "Kafka process not found"
        rm -f "${LOG_DIR}/kafka.pid"
        log_info "Kafka stopped."
    else
        log_warn "Kafka PID file not found. Kafka may not be running."
    fi
}

stop_zookeeper() {
    if [ -f "${LOG_DIR}/zookeeper.pid" ]; then
        PID=$(cat "${LOG_DIR}/zookeeper.pid")
        log_info "Stopping Zookeeper (PID: ${PID})..."
        kill "${PID}" 2>/dev/null || log_warn "Zookeeper process not found"
        rm -f "${LOG_DIR}/zookeeper.pid"
        log_info "Zookeeper stopped."
    else
        log_warn "Zookeeper PID file not found. Zookeeper may not be running."
    fi
}

main() {
    log_info "Stopping Kafka services..."
    stop_kafka
    sleep 2
    stop_zookeeper
    log_info "All services stopped."
}

main "$@"
