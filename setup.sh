#!/usr/bin/env bash
# =============================================================================
# setup.sh - Full setup for Flight Delay Pipeline on Ubuntu
# Run as your normal user (NOT root). The script will use sudo where needed.
# Usage:  bash setup.sh
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
KAFKA_VERSION="3.7.0"
SCALA_VERSION="2.12"
KAFKA_DIR="$HOME/kafka"
SPARK_VERSION="3.5.0"
SPARK_DIR="$HOME/spark"
JAVA_PKG="openjdk-11-jdk"

# Colours
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; NC='\033[0m'
info()  { echo -e "${GREEN}[INFO]${NC}  $*"; }
warn()  { echo -e "${YELLOW}[WARN]${NC}  $*"; }
error() { echo -e "${RED}[ERROR]${NC} $*"; exit 1; }

# ─────────────────────────────────────────────────────────────────────────────
info "=== Step 1: System packages ==="
sudo apt-get update -qq
sudo apt-get install -y "$JAVA_PKG" python3 python3-pip python3-venv curl wget gnupg \
     lsb-release software-properties-common 2>/dev/null

java -version 2>&1 | head -1
info "Java installed."

# ─────────────────────────────────────────────────────────────────────────────
info "=== Step 2: Install MongoDB ==="
if ! command -v mongod &>/dev/null; then
    DISTRO=$(lsb_release -sc)
    # Add MongoDB repo
    curl -fsSL https://www.mongodb.org/static/pgp/server-7.0.asc \
        | sudo gpg --dearmor -o /usr/share/keyrings/mongodb-server-7.0.gpg
    echo "deb [ arch=amd64,arm64 signed-by=/usr/share/keyrings/mongodb-server-7.0.gpg ] \
https://repo.mongodb.org/apt/ubuntu ${DISTRO}/mongodb-org/7.0 multiverse" \
        | sudo tee /etc/apt/sources.list.d/mongodb-org-7.0.list
    sudo apt-get update -qq
    sudo apt-get install -y mongodb-org
    info "MongoDB installed."
else
    info "MongoDB already installed."
fi

# ─────────────────────────────────────────────────────────────────────────────
info "=== Step 3: Download Apache Kafka $KAFKA_VERSION ==="
if [ ! -d "$KAFKA_DIR" ]; then
    KAFKA_TGZ="kafka_${SCALA_VERSION}-${KAFKA_VERSION}.tgz"
    KAFKA_URL="https://downloads.apache.org/kafka/${KAFKA_VERSION}/${KAFKA_TGZ}"
    warn "Downloading Kafka (~100 MB) ..."
    wget -q --show-progress "$KAFKA_URL" -O /tmp/"$KAFKA_TGZ"
    mkdir -p "$KAFKA_DIR"
    tar -xzf /tmp/"$KAFKA_TGZ" --strip-components=1 -C "$KAFKA_DIR"
    rm /tmp/"$KAFKA_TGZ"
    info "Kafka extracted to $KAFKA_DIR"
else
    info "Kafka already at $KAFKA_DIR"
fi

# ─────────────────────────────────────────────────────────────────────────────
info "=== Step 4: Download Apache Spark $SPARK_VERSION ==="
if [ ! -d "$SPARK_DIR" ]; then
    SPARK_TGZ="spark-${SPARK_VERSION}-bin-hadoop3.tgz"
    SPARK_URL="https://downloads.apache.org/spark/spark-${SPARK_VERSION}/${SPARK_TGZ}"
    warn "Downloading Spark (~300 MB) ..."
    wget -q --show-progress "$SPARK_URL" -O /tmp/"$SPARK_TGZ"
    mkdir -p "$SPARK_DIR"
    tar -xzf /tmp/"$SPARK_TGZ" --strip-components=1 -C "$SPARK_DIR"
    rm /tmp/"$SPARK_TGZ"
    info "Spark extracted to $SPARK_DIR"
else
    info "Spark already at $SPARK_DIR"
fi

# ─────────────────────────────────────────────────────────────────────────────
info "=== Step 5: Set environment variables ==="
PROFILE_FILE="$HOME/.bashrc"
ENV_BLOCK="
# ── Flight Delay Pipeline env ──────────────────────────────
export JAVA_HOME=\$(readlink -f /usr/bin/java | sed 's|/bin/java||')
export KAFKA_HOME=$KAFKA_DIR
export SPARK_HOME=$SPARK_DIR
export PATH=\$PATH:\$KAFKA_HOME/bin:\$SPARK_HOME/bin
# ──────────────────────────────────────────────────────────
"
if ! grep -q "Flight Delay Pipeline env" "$PROFILE_FILE" 2>/dev/null; then
    echo "$ENV_BLOCK" >> "$PROFILE_FILE"
    info "Environment variables added to $PROFILE_FILE"
else
    info "Environment variables already set."
fi

export JAVA_HOME="$(readlink -f /usr/bin/java | sed 's|/bin/java||')"
export KAFKA_HOME="$KAFKA_DIR"
export SPARK_HOME="$SPARK_DIR"
export PATH="$PATH:$KAFKA_HOME/bin:$SPARK_HOME/bin"

# ─────────────────────────────────────────────────────────────────────────────
info "=== Step 6: Python virtual environment ==="
VENV_DIR="$SCRIPT_DIR/.venv"
if [ ! -d "$VENV_DIR" ]; then
    python3 -m venv "$VENV_DIR"
    info "Virtual environment created at $VENV_DIR"
fi

source "$VENV_DIR/bin/activate"
pip install --upgrade pip -q
pip install -r "$SCRIPT_DIR/requirements.txt" -q
info "Python packages installed."

# ─────────────────────────────────────────────────────────────────────────────
info "=== Step 7: Create Kafka log dirs ==="
mkdir -p /tmp/kafka-logs /tmp/zookeeper

# ─────────────────────────────────────────────────────────────────────────────
info ""
info "================================================================"
info "  Setup complete!  Next steps (open 5 terminals):"
info "================================================================"
info ""
info "  Terminal 0 – Start MongoDB:"
info "    sudo systemctl start mongod   (or: sudo mongod --dbpath /data/db)"
info ""
info "  Terminal 1 – Start Zookeeper:"
info "    $KAFKA_DIR/bin/zookeeper-server-start.sh \\"
info "      $KAFKA_DIR/config/zookeeper.properties"
info ""
info "  Terminal 2 – Start Kafka, then create topic:"
info "    $KAFKA_DIR/bin/kafka-server-start.sh \\"
info "      $KAFKA_DIR/config/server.properties"
info "    # In a 6th terminal after Kafka is up:"
info "    $KAFKA_DIR/bin/kafka-topics.sh --create --topic flight_delays \\"
info "      --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1"
info ""
info "  Terminal 3 – Train models (once only):"
info "    source $VENV_DIR/bin/activate"
info "    cd $SCRIPT_DIR"
info "    python data/data_load.py   # downloads dataset"
info "    python models/train_model.py"
info ""
info "  Terminal 4 – Start Spark consumer:"
info "    source $VENV_DIR/bin/activate"
info "    cd $SCRIPT_DIR"
info "    $SPARK_DIR/bin/spark-submit \\"
info "      --packages org.apache.spark:spark-sql-kafka-0-10_${SCALA_VERSION}:${SPARK_VERSION} \\"
info "      spark/consume_and_predict.py"
info ""
info "  Terminal 5 – Start Kafka producer:"
info "    source $VENV_DIR/bin/activate"
info "    cd $SCRIPT_DIR"
info "    python producer/flight_producer.py"
info ""
info "  Terminal 6 – Start dashboard:"
info "    source $VENV_DIR/bin/activate"
info "    cd $SCRIPT_DIR"
info "    streamlit run dashboard/app.py"
info "    # Open: http://localhost:8501"
info ""
info "================================================================"
info "  A helper script 'run_pipeline.sh' has been generated."
info "  Run:  bash run_pipeline.sh  to start everything at once."
info "================================================================"

# ─────────────────────────────────────────────────────────────────────────────
# Generate the runner convenience script
cat > "$SCRIPT_DIR/run_pipeline.sh" <<'RUNNER'
#!/usr/bin/env bash
# run_pipeline.sh - Start all pipeline services in background tmux panes
# Requires tmux: sudo apt install tmux
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
KAFKA_HOME="$HOME/kafka"
SPARK_HOME="$HOME/spark"
VENV="$SCRIPT_DIR/.venv/bin/activate"
SESSION="flight"

if ! command -v tmux &>/dev/null; then
    echo "tmux not found. Install with: sudo apt install tmux"
    exit 1
fi

tmux kill-session -t $SESSION 2>/dev/null || true
tmux new-session -d -s $SESSION -x 220 -y 50

# MongoDB
tmux rename-window -t $SESSION:0 "mongo"
tmux send-keys -t $SESSION:0 "sudo systemctl start mongod && echo 'MongoDB started'" Enter

sleep 2

# Zookeeper
tmux new-window -t $SESSION -n "zookeeper"
tmux send-keys -t $SESSION:zookeeper \
  "$KAFKA_HOME/bin/zookeeper-server-start.sh $KAFKA_HOME/config/zookeeper.properties" Enter

sleep 5

# Kafka
tmux new-window -t $SESSION -n "kafka"
tmux send-keys -t $SESSION:kafka \
  "$KAFKA_HOME/bin/kafka-server-start.sh $KAFKA_HOME/config/server.properties" Enter

sleep 8

# Create topic (ignore if exists)
tmux new-window -t $SESSION -n "topic"
tmux send-keys -t $SESSION:topic \
  "$KAFKA_HOME/bin/kafka-topics.sh --create --topic flight_delays \
   --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1 \
   --if-not-exists && echo 'Topic ready'" Enter

sleep 2

# Spark consumer
tmux new-window -t $SESSION -n "spark"
tmux send-keys -t $SESSION:spark \
  "source $VENV && cd $SCRIPT_DIR && \
   $SPARK_HOME/bin/spark-submit \
   --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
   spark/consume_and_predict.py" Enter

sleep 5

# Kafka producer
tmux new-window -t $SESSION -n "producer"
tmux send-keys -t $SESSION:producer \
  "source $VENV && cd $SCRIPT_DIR && python producer/flight_producer.py" Enter

sleep 2

# Dashboard
tmux new-window -t $SESSION -n "dashboard"
tmux send-keys -t $SESSION:dashboard \
  "source $VENV && cd $SCRIPT_DIR && streamlit run dashboard/app.py" Enter

echo ""
echo "All services started in tmux session '$SESSION'."
echo "Attach with:  tmux attach -t $SESSION"
echo "Dashboard:    http://localhost:8501"
RUNNER

chmod +x "$SCRIPT_DIR/run_pipeline.sh"
info "run_pipeline.sh created."
