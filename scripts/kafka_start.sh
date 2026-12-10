#!/usr/bin/env bash
# Start a native single-node Kafka (KRaft). Requires:  brew install kafka   (and Java 17+)
cd "$(dirname "$0")/.."
export JAVA_HOME=${JAVA_HOME:-/opt/homebrew/opt/openjdk@17}
export KAFKA_HEAP_OPTS="-Xms256m -Xmx768m"
KB=/opt/homebrew/opt/kafka/bin
DATA="$PWD/.kafka-data"
CFG="$PWD/kafka/server.properties"
if nc -z 127.0.0.1 9092 2>/dev/null; then echo "[kafka] already running"; exit 0; fi
rm -rf "$DATA"; mkdir -p "$DATA"
TMP=$(mktemp); cp "$CFG" "$TMP"; echo "log.dirs=$DATA" >> "$TMP"
cp "$TMP" "$DATA/server.properties"
CID=$("$KB/kafka-storage" random-uuid)
"$KB/kafka-storage" format -t "$CID" -c "$DATA/server.properties" >/dev/null
nohup "$KB/kafka-server-start" "$DATA/server.properties" > "$DATA/kafka.log" 2>&1 &
echo $! > "$DATA/kafka.pid"
for i in $(seq 1 60); do nc -z 127.0.0.1 9092 2>/dev/null && { echo "[kafka] up (pid $(cat "$DATA/kafka.pid"))"; exit 0; }; sleep 1; done
echo "[kafka] failed to start, see $DATA/kafka.log"; tail -20 "$DATA/kafka.log"; exit 1
