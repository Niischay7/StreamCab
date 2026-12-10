#!/usr/bin/env bash
# One-command reproduction (prerequisites: brew install kafka openjdk@17 python@3.12).
#   ./run_all.sh            -> start Kafka, run the DEFAULT experiment (about 5 minutes), print a summary
#   ./run_all.sh suite      -> additionally run every experiment of the assignment (about 35 minutes)
set -euo pipefail
cd "$(dirname "$0")"

if [ ! -x .venv/bin/python ]; then
  echo "[setup] creating Python 3.12 virtualenv"
  PYBIN=$(command -v python3.12 || echo /opt/homebrew/opt/python@3.12/bin/python3.12)
  "$PYBIN" -m venv .venv
  .venv/bin/pip install -q pyspark==3.5.3 confluent-kafka pyarrow pandas numpy pyyaml mmh3 psutil setuptools
fi
export JAVA_HOME=${JAVA_HOME:-/opt/homebrew/opt/openjdk@17}      # Spark 3.5 needs Java 8/11/17

echo "[kafka] starting native single-node Kafka (KRaft, no Docker)"
scripts/kafka_start.sh

if [ "${1:-}" = "suite" ]; then
  scripts/run_suite.sh
else
  .venv/bin/python scripts/run_experiment.py --run-id default
fi
echo; echo "results/results.jsonl  results/experiment_summary.csv  runs/<run_id>/ (logs, config, per-run results)"
