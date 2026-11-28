#!/usr/bin/env bash
set -euo pipefail

# Setup script for zk-Analytics local E2E testing environment.
#
# This script installs and configures:
#   - Docker (with no-sudo access)
#   - Docker Compose
#   - CMake (for rdkafka build)
#   - FoundationDB (client + server via Docker)
#   - RISC0 toolchain
#   - Kafka (via Docker)
#   - Rust build dependencies
#
# Usage:
#   ./scripts/setup/setup_local_e2e.sh [--all|--docker|--fdb|--fdb-client|--risc0|--kafka|--deps]
#
# After setup, run:
#   ./scripts/eval/run_local_e2e.sh start

set -e

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT_DIR"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

log_info() { echo -e "${GREEN}[INFO]${NC} $1"; }
log_warn() { echo -e "${YELLOW}[WARN]${NC} $1"; }
log_error() { echo -e "${RED}[ERROR]${NC} $1"; }

# A newly added docker-group membership does not affect this running shell.
# Keep --all genuinely one-shot by using sudo only until the next login makes
# the group membership effective.
docker_cmd() {
    if docker info &>/dev/null; then
        docker "$@"
    else
        sudo docker "$@"
    fi
}

docker_compose_cmd() {
    if docker info &>/dev/null; then
        docker-compose "$@"
    else
        sudo docker-compose "$@"
    fi
}

# Detect OS
detect_os() {
    if [[ -f /etc/os-release ]]; then
        . /etc/os-release
        OS=$ID
        VERSION=$VERSION_ID
    else
        log_error "Cannot detect OS. This script supports Ubuntu/Debian."
        exit 1
    fi
    log_info "Detected OS: $OS $VERSION"
}

# Install system dependencies
install_deps() {
    log_info "Installing system dependencies..."

    sudo apt-get update
    sudo apt-get install -y \
        build-essential \
        clang \
        libclang-dev \
        cmake \
        pkg-config \
        libssl-dev \
        libcurl4-openssl-dev \
        libsasl2-dev \
        libzstd-dev \
        liblz4-dev \
        zlib1g-dev \
        curl \
        wget \
        git \
        tmux \
        jq \
        lsof \
        net-tools \
        python3 \
        python3-matplotlib

    log_info "System dependencies installed"
}

# Install Docker
install_docker() {
    if command -v docker &>/dev/null; then
        log_info "Docker already installed: $(docker --version)"
    else
        log_info "Installing Docker..."

        # Remove old versions
        sudo apt-get remove -y docker docker-engine docker.io containerd runc 2>/dev/null || true

        # Install prerequisites
        sudo apt-get update
        sudo apt-get install -y \
            ca-certificates \
            curl \
            gnupg \
            lsb-release

        # Add Docker GPG key
        sudo install -m 0755 -d /etc/apt/keyrings
        curl -fsSL https://download.docker.com/linux/ubuntu/gpg | sudo gpg --dearmor -o /etc/apt/keyrings/docker.gpg
        sudo chmod a+r /etc/apt/keyrings/docker.gpg

        # Add Docker repository
        echo \
            "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu \
            $(. /etc/os-release && echo "$VERSION_CODENAME") stable" | \
            sudo tee /etc/apt/sources.list.d/docker.list > /dev/null

        # Install Docker
        sudo apt-get update
        sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin

        log_info "Docker installed"
    fi

    # Add current user to docker group (no sudo required)
    if ! groups "$USER" | grep -q docker; then
        log_info "Adding $USER to docker group..."
        sudo usermod -aG docker "$USER"
        log_warn "You need to log out and log back in for docker group to take effect."
        log_warn "Or run: newgrp docker"
    else
        log_info "User $USER already in docker group"
    fi

    # Install docker-compose standalone (for older scripts)
    if ! command -v docker-compose &>/dev/null; then
        log_info "Installing docker-compose standalone..."
        sudo curl -L "https://github.com/docker/compose/releases/latest/download/docker-compose-$(uname -s)-$(uname -m)" \
            -o /usr/local/bin/docker-compose
        sudo chmod +x /usr/local/bin/docker-compose
    fi

    # Start Docker service
    sudo systemctl enable docker
    sudo systemctl start docker

    log_info "Docker setup complete"
}

# Install only the FoundationDB client. Distributed workers connect to the
# shared server and must not start their own FoundationDB server containers.
install_fdb_client() {
    FDB_VERSION="${FDB_VERSION:-7.1.61}"

    if command -v fdbcli &>/dev/null; then
        log_info "FoundationDB CLI already installed"
    else
        log_info "Installing FoundationDB ${FDB_VERSION}..."

        cd /tmp

        # Download FDB packages
        wget -q "https://github.com/apple/foundationdb/releases/download/${FDB_VERSION}/foundationdb-clients_${FDB_VERSION}-1_amd64.deb" \
            -O foundationdb-clients.deb

        # Install client only (we'll use Docker for server)
        sudo dpkg -i foundationdb-clients.deb || sudo apt-get install -f -y

        rm -f foundationdb-clients.deb

        cd "$ROOT_DIR"
        log_info "FoundationDB client installed"
    fi
}

# Install the FoundationDB client and start a local server.
install_fdb() {
    install_fdb_client
    local public_address="${FDB_PUBLIC_ADDRESS:-${KAFKA_EXTERNAL_IP:-${KAFKA_HOST:-}}}"
    local new_database=0 current_cluster
    if [[ -n "$public_address" ]]; then
        public_address="$(python3 - "$public_address" <<'PY'
import ipaddress, json, socket, subprocess, sys
try:
    address = ipaddress.IPv4Address(socket.gethostbyname(sys.argv[1]))
except (ValueError, OSError) as error:
    sys.exit(f'Cannot resolve the FDB coordinator IPv4 address: {error}')
interfaces = json.loads(subprocess.check_output(['ip', '-j', '-4', 'address', 'show']))
local_addresses = {a['local'] for i in interfaces for a in i.get('addr_info', [])}
if address.is_loopback or address.is_unspecified or str(address) not in local_addresses:
    sys.exit('FDB_PUBLIC_ADDRESS must be a non-loopback IPv4 address assigned to this coordinator')
print(address)
PY
        )"
    fi
    if [[ "${FDB_RESET:-0}" == 1 ]]; then
        [[ -n "$public_address" ]] || {
            log_error "FDB_RESET=1 requires FDB_PUBLIC_ADDRESS (the coordinator's reachable IPv4 address)"; return 2;
        }
        log_warn "FDB_RESET=1: deleting the fdb container and its anonymous data volume"
        if docker_cmd inspect fdb >/dev/null 2>&1; then
            docker_cmd rm -fv fdb
        fi
    fi

    # Create FDB config directory
    sudo mkdir -p /etc/foundationdb
    sudo chown "$USER:$(id -gn)" /etc/foundationdb 2>/dev/null || true

    # Start FDB via Docker
    log_info "Starting FoundationDB via Docker..."

    if docker_cmd ps -a --format '{{.Names}}' | grep -q '^fdb$'; then
        docker_cmd start fdb >/dev/null
        if [[ -n "$public_address" ]]; then
            current_cluster="$(docker_cmd exec fdb cat /var/fdb/fdb.cluster)" || {
                log_error "Existing FDB must be running to validate its address; its data has been preserved"; exit 2;
            }
            if [[ "$current_cluster" != *"@${public_address}:4500" ]]; then
                log_error "Existing FDB advertises a different address. Migrate its data, or explicitly use FDB_RESET=1 to DELETE the database and recreate it at FDB_PUBLIC_ADDRESS=$public_address."
                exit 2
            fi
        fi
    else
        new_database=1
        if [[ -n "$public_address" ]]; then
          docker_cmd run -d --name fdb --restart unless-stopped \
            --network host -e FDB_PUBLIC_ADDRESS="$public_address" \
            --entrypoint /bin/bash foundationdb/foundationdb:7.1.25 -c '
              printf "docker:docker@%s:4500\n" "$FDB_PUBLIC_ADDRESS" > /var/fdb/fdb.cluster
              exec fdbserver --cluster-file /var/fdb/fdb.cluster \
                --listen-address "$FDB_PUBLIC_ADDRESS:4500" \
                --public-address "$FDB_PUBLIC_ADDRESS:4500" \
                --datadir /var/fdb/data --logdir /var/fdb/logs'
        else
          docker_cmd run -d \
            --name fdb \
            --restart unless-stopped \
            -p 4500:4500 \
            foundationdb/foundationdb:7.1.25
        fi
    fi

    # Wait for FDB to start
    sleep 3

    # Copy cluster file from container
    log_info "Configuring FDB cluster file..."
    docker_cmd exec fdb cat /var/fdb/fdb.cluster | sudo tee /etc/foundationdb/fdb.cluster >/dev/null

    # Initialize database if needed
    if (( new_database )); then
        log_info "Initializing FDB database..."
        timeout 30 fdbcli -C /etc/foundationdb/fdb.cluster --exec "configure new single ssd"
    fi

    # Verify connection
    if timeout 30 fdbcli -C /etc/foundationdb/fdb.cluster --exec "status minimal" 2>&1 | grep -q "Healthy\|The database is available"; then
        log_info "FoundationDB is healthy"
    else
        log_error "FoundationDB is unavailable; inspect 'docker logs fdb' and /etc/foundationdb/fdb.cluster"
        return 1
    fi

    log_info "FoundationDB setup complete"
}

# Create required directories
create_directories() {
    log_info "Creating required directories..."

    cd "$ROOT_DIR"

    # Create tmp directories for RISC0 builds to avoid compilation errors
    log_info "Creating temporary build directories..."
    mkdir -p target/tmp target/tmp

    # Create RocksDB directories for runtime
    log_info "Creating RocksDB directories..."
    sudo mkdir -p /mydata/rocksdb /mydata/rocksdb_secondary /mydata/rocksdb_agg \
        /mydata/zk-analytics-runs
    sudo chown -R "$USER:$(id -gn)" /mydata/rocksdb /mydata/rocksdb_secondary \
        /mydata/rocksdb_agg /mydata/zk-analytics-runs

    log_info "All directories created successfully"
}

# Install the latest stable Rust/Cargo even if distro Rust is already present.
install_rust() {
    local cargo_home="${CARGO_HOME:-$HOME/.cargo}"
    export PATH="$cargo_home/bin:$PATH"
    if ! command -v rustup &>/dev/null; then
        log_info "Installing rustup..."
        curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
    fi

    # Host toolchain pinned in rust-toolchain.toml (the version the artifact
    # was tested with). RISC0 guest builds explicitly select their own toolchain.
    local host_rust="${HOST_RUST_VERSION:-1.98.1}"
    log_info "Installing Rust ${host_rust}..."
    rustup toolchain install "$host_rust" --profile minimal -c rustfmt -c clippy
    rustup default "$host_rust"
    export RUSTUP_TOOLCHAIN="$host_rust"
    hash -r
    log_info "Using $(rustc --version) / $(cargo --version)"

    # A child script cannot update its caller's PATH. Persist the preference
    # for new shells, including when Cargo was already later in PATH.
    local profile path_line='export PATH="${CARGO_HOME:-$HOME/.cargo}/bin:$PATH"'
    for profile in "$HOME/.bashrc" "$HOME/.profile" "$HOME/.bash_profile" "$HOME/.bash_login" "$HOME/.zshrc"; do
        if [[ "$profile" == "$HOME/.bashrc" || "$profile" == "$HOME/.profile" || -f "$profile" ]]; then
            if ! grep -qxF "$path_line" "$profile" 2>/dev/null; then
                printf '\n# Prefer rustup Rust and Cargo over system packages.\n%s\n' "$path_line" >> "$profile"
            fi
        fi
    done
    log_info 'For an already-open shell, run: export PATH="${CARGO_HOME:-$HOME/.cargo}/bin:$PATH"; hash -r'
}

# Install Rust and RISC0
install_risc0() {
    install_rust

    # Install RISC0 toolchain
    log_info "Installing RISC0 toolchain..."

    if ! command -v rzup &>/dev/null; then
        curl -L https://risczero.com/install | bash
        export PATH="$HOME/.risc0/bin:$PATH"
    fi

    # Install the RISC0 component versions the artifact was tested with.
    # r0vm must match the risc0-zkvm crate in Cargo.lock; the guest Rust
    # toolchain must be >= 1.90 for the ruint version in Cargo.lock.
    if command -v rzup &>/dev/null; then
        rzup install r0vm "${RISC0_R0VM_VERSION:-3.0.5}"
        rzup install cargo-risczero "${RISC0_R0VM_VERSION:-3.0.5}"
        rzup install rust "${RISC0_RUST_VERSION:-1.97.0}"
        rzup install cpp "${RISC0_CPP_VERSION:-2024.1.5}"
        log_info "RISC0 toolchain installed"
    else
        log_warn "rzup not found in PATH. Add ~/.risc0/bin to PATH and run: rzup install"
    fi

    # Add to shell profile
    PROFILE_FILE="$HOME/.bashrc"
    if [[ -f "$HOME/.zshrc" ]]; then
        PROFILE_FILE="$HOME/.zshrc"
    fi

    if ! grep -q "risc0" "$PROFILE_FILE" 2>/dev/null; then
        echo 'export PATH="$HOME/.risc0/bin:$PATH"' >> "$PROFILE_FILE"
        log_info "Added RISC0 to $PROFILE_FILE"
    fi

    log_info "RISC0 setup complete"
}

# Setup Kafka via Docker
setup_kafka() {
    log_info "Setting up Kafka via Docker..."

    # Create docker-compose file if not exists
    COMPOSE_FILE="$ROOT_DIR/scripts/docker-compose-kafka.yml"

    if [[ ! -f "$COMPOSE_FILE" ]]; then
        log_info "Creating docker-compose-kafka.yml..."
        cat > "$COMPOSE_FILE" << 'EOF'
version: '3.8'

services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    container_name: zookeeper
    restart: unless-stopped
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    container_name: kafka
    restart: unless-stopped
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
      - "29092:29092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"

  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    container_name: kafka-ui
    restart: unless-stopped
    depends_on:
      - kafka
    ports:
      - "8080:8080"
    environment:
      KAFKA_CLUSTERS_0_NAME: local
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:29092
      KAFKA_CLUSTERS_0_ZOOKEEPER: zookeeper:2181
EOF
    fi

    # Start Kafka
    cd "$ROOT_DIR/scripts"
    docker_compose_cmd -f docker-compose-kafka.yml up -d

    # Wait for Kafka to be ready
    log_info "Waiting for Kafka to be ready..."
    sleep 10

    # Create topic
    log_info "Creating Kafka topic: raw_events"
    docker_cmd exec kafka kafka-topics --bootstrap-server localhost:9092 \
        --create --topic raw_events \
        --partitions 16 --replication-factor 1 \
        --config retention.ms=604800000 2>/dev/null || true

    # Verify
    if docker_cmd exec kafka kafka-topics --bootstrap-server localhost:9092 --list | grep -q raw_events; then
        log_info "Kafka topic 'raw_events' created"
    else
        log_warn "Failed to create Kafka topic"
    fi

    cd "$ROOT_DIR"
    log_info "Kafka setup complete"
}

# Build zk-Analytics project
build_project() {
    log_info "Building zk-Analytics project..."

    cd "$ROOT_DIR"

    # Create required directories first
    create_directories

    # Build with required features
    log_info "Building data source..."
    cargo build --release -p data_source --features kafka

    log_info "Building aggregator with kafka + fdb features..."
    cargo build --release -p aggregator --features "kafka fdb"

    log_info "Building querier with fdb feature..."
    cargo build --release -p querier --features fdb

    log_info "Build complete"
}

# Print status summary
print_status() {
    echo ""
    echo "======================================"
    echo "  zk-Analytics E2E Setup Status"
    echo "======================================"
    echo ""

    # Docker
    if command -v docker &>/dev/null && docker_cmd info &>/dev/null; then
        echo -e "Docker:        ${GREEN}OK${NC} ($(docker --version | cut -d' ' -f3 | tr -d ','))"
    else
        echo -e "Docker:        ${RED}NOT READY${NC} (may need: newgrp docker)"
    fi

    # Docker Compose
    if command -v docker-compose &>/dev/null; then
        echo -e "Docker Compose: ${GREEN}OK${NC}"
    else
        echo -e "Docker Compose: ${RED}MISSING${NC}"
    fi

    # CMake
    if command -v cmake &>/dev/null; then
        echo -e "CMake:         ${GREEN}OK${NC} ($(cmake --version | head -1 | cut -d' ' -f3))"
    else
        echo -e "CMake:         ${RED}MISSING${NC}"
    fi

    # Rust
    if command -v rustc &>/dev/null; then
        echo -e "Rust:          ${GREEN}OK${NC} ($(rustc --version | cut -d' ' -f2))"
    else
        echo -e "Rust:          ${RED}MISSING${NC}"
    fi

    # RISC0
    if command -v rzup &>/dev/null; then
        echo -e "RISC0:         ${GREEN}OK${NC}"
    else
        echo -e "RISC0:         ${YELLOW}NOT IN PATH${NC} (add ~/.risc0/bin to PATH)"
    fi

    # FoundationDB
    if command -v fdbcli &>/dev/null; then
        if fdbcli --exec "status minimal" 2>&1 | grep -q "Healthy\|available"; then
            echo -e "FoundationDB:  ${GREEN}OK${NC} (healthy)"
        else
            echo -e "FoundationDB:  ${YELLOW}NEEDS INIT${NC} (run: fdbcli --exec 'configure new single ssd')"
        fi
    else
        echo -e "FoundationDB:  ${RED}MISSING${NC}"
    fi

    # Kafka
    if docker_cmd ps --format '{{.Names}}' 2>/dev/null | grep -q '^kafka$'; then
        echo -e "Kafka:         ${GREEN}RUNNING${NC}"
    else
        echo -e "Kafka:         ${RED}NOT RUNNING${NC}"
    fi

    # FDB Container
    if docker_cmd ps --format '{{.Names}}' 2>/dev/null | grep -q '^fdb$'; then
        echo -e "FDB Container: ${GREEN}RUNNING${NC}"
    else
        echo -e "FDB Container: ${RED}NOT RUNNING${NC}"
    fi

    echo ""
    echo "======================================"
    echo ""
    echo "Next steps:"
    echo "  1. If Docker group changed: log out and log back in, or run 'newgrp docker'"
    echo "  2. Run the E2E test: ./scripts/eval/run_local_e2e.sh start"
    echo "  3. Attach to tmux: tmux attach -t zktelemetry-e2e"
    echo ""
}

# Main
usage() {
    echo "Usage: $0 [OPTIONS]"
    echo ""
    echo "Options:"
    echo "  --all      Install everything (default)"
    echo "  --deps     Install system dependencies only"
    echo "  --docker   Install Docker only"
    echo "  --fdb      Install FoundationDB only"
    echo "  --fdb-client Install the FoundationDB client only (no local server)"
    echo "  --risc0    Update stable Rust/Cargo and install the RISC0 toolchain"
    echo "  --kafka    Setup Kafka only"
    echo "  --dirs     Create required directories only (tmp, rocksdb)"
    echo "  --build    Build project only"
    echo "  --status   Show status only"
    echo "  --help     Show this help"
    echo ""
    echo "FDB_PUBLIC_ADDRESS=IPv4  Advertise the coordinator's reachable address (also accepts KAFKA_EXTERNAL_IP/KAFKA_HOST)"
    echo "FDB_RESET=1              DELETE and recreate the local FDB database; requires a reachable address"
    echo ""
    exit 0
}

main() {
    detect_os

    case "${1:-all}" in
        --all|all)
            install_deps
            install_docker
            install_fdb
            install_risc0
            setup_kafka
            build_project
            print_status
            # Reload shell configuration here; the caller's shell still needs
            # its own reload because this script runs as a child process.
            if [[ -f "$HOME/.bashrc" ]]; then
                source "$HOME/.bashrc"
            fi
            log_info 'To refresh PATH in your current terminal, run: source ~/.bashrc'
            ;;
        --deps|deps)
            install_deps
            ;;
        --docker|docker)
            install_docker
            ;;
        --fdb|fdb)
            install_fdb
            ;;
        --fdb-client|fdb-client)
            install_fdb_client
            ;;
        --risc0|risc0)
            install_risc0
            ;;
        --kafka|kafka)
            setup_kafka
            ;;
        --dirs|dirs)
            create_directories
            ;;
        --build|build)
            build_project
            ;;
        --status|status)
            print_status
            ;;
        --help|help|-h)
            usage
            ;;
        *)
            log_error "Unknown option: $1"
            usage
            ;;
    esac
}

main "$@"
