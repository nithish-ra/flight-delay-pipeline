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
