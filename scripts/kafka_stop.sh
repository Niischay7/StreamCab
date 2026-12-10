#!/usr/bin/env bash
cd "$(dirname "$0")/.."
[ -f .kafka-data/kafka.pid ] && kill "$(cat .kafka-data/kafka.pid)" 2>/dev/null && echo "[kafka] stopped"
