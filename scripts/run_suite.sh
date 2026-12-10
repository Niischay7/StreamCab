#!/usr/bin/env bash
# All experiments of the assignment, sequentially (every run recreates the Kafka topics and checkpoints).
# usage: scripts/run_suite.sh            (about 40 minutes on a laptop)
# The medium rate is chosen close to the measured capacity of this laptop (Stage 1/2 process ~15-20k ev/s when busy).
set -u
cd "$(dirname "$0")/.."
PY=.venv/bin/python
RUN="$PY scripts/run_experiment.py"
MED=${MED_RATE:-12000}
HIGH=${HIGH_RATE:-30000}

$RUN --run-id default                                             # config.yaml as is: 4 partitions, 4 consumers, K1, 1000 ev/s
# Task 4.2: partitions / consumers (same segment, same rate)
$RUN --run-id P1 --partitions 1 --consumers 1 --rate $MED
$RUN --run-id P2 --partitions 4 --consumers 1 --rate $MED
$RUN --run-id P3 --partitions 4 --consumers 4 --rate $MED         # = K1 (key pickup_zone) = "medium" rate
$RUN --run-id P4 --partitions 4 --consumers 6 --rate $MED
# Task 4.3: key experiment
$RUN --run-id K2 --partitions 4 --consumers 4 --key none --rate $MED
# Task 4.4: producer rate (4 partitions, 4 consumers); medium = P3
$RUN --run-id R-low --rate 1000
$RUN --run-id R-high --rate $HIGH
# Task 5: kill -9 Stage 2 while the producer is running, restart with the same checkpoint
$RUN --run-id restart --rate 2000 --restart-stage2 --restart-at 0.4 --restart-down-sec 10
# extras: undersized Bloom filter (false-positive demo), classic DGIM r=2
$RUN --run-id bloom-small --rate 4000 --max-events 60000 --set bloom_expected_items=20000
$RUN --run-id dgim-r2 --rate 4000 --max-events 60000 --set dgim_r=2
# optional: the same partition test BELOW capacity (4000 ev/s): everything keeps up, no difference expected
if [ "${EXTRA:-0}" = "1" ]; then
  for cfg in "P1-4k 1 1" "P2-4k 4 1" "P3-4k 4 4" "P4-4k 4 6"; do set -- $cfg
    $RUN --run-id $1 --partitions $2 --consumers $3 --rate 4000; done
  $RUN --run-id K2-4k --key none --rate 4000
fi
$PY scripts/summarize.py
