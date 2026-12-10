# Kafka + Spark Structured Streaming Taxi Pipeline

A real-time analytics pipeline over **NYC Yellow Taxi trips (Jan 2026)**. A producer replays trips into **Apache Kafka**, three **PySpark Structured Streaming** stages clean, summarise and compare them with streaming algorithms (**Bloom filter, reservoir & entity sampling, HyperLogLog, DGIM, MinHash-LSH**), and a final consumer collects all results. Each run is fully configurable and recorded under `runs/<run_id>/`.

> Course project: Big Data Analytics (BDA), Assignment 2, implementation 1. A later implementation of the same assignment is in [kafka-taxi-stream-analytics](https://github.com/Niischay7/kafka-taxi-stream-analytics).

![Architecture](architecture.png)

```
producer → taxi.raw → Stage 1 (clean, enrich, Bloom) → taxi.clean → { Stage 2 → taxi.metrics , Stage 3 → taxi.lsh } → final consumer → results.jsonl
```

## Algorithm results (default run: 200,000 trips at 1,000 events/s)

| Algorithm | Result |
|---|---|
| **Bloom filter** (1.9M bits, k = 7) | FP rate **0.149 %**, FN rate **0 %**. An undersized filter gives 11.8 % FP. |
| **Reservoir sampling** (k = 100 / 1K / 10K) | mean-fare error 0.96 % / 0.71 % / 0.40 % |
| **Event vs entity sampling** | Event sampling is biased (−7.3 pp). Entity sampling is unbiased but noisier (RMSE 7.2 vs 8.9). |
| **HyperLogLog** (p = 12, 4 KB) | distinct-route error **0.91 %**, compared with ~200 KB for an exact set |
| **DGIM** (r = 8) | last-k count error **~2.3 %** with 54 buckets (r = 2: 7.5 %, 15 buckets) |
| **MinHash-LSH** (100 hashes, 20×5 bands) | recall 0.55 at J ≥ 0.5, 89 % fewer candidate pairs. 50×2 and 10×10 show the S-curve trade-off. |

## Kafka scaling experiments (200K trips at 12,000 events/s)

| Run | Partitions | Consumers | Key | p50 / p95 latency | Max lag (raw) |
|---|---|---|---|---|---|
| P1 | 1 | 1 | pickup zone | 11.8 s / 14.6 s | 86,922 |
| P2 | 4 | 1 | pickup zone | 2.4 s / 5.1 s | 12,965 |
| P3 | 4 | 4 | pickup zone | 4.5 s / 8.0 s | 34,931 |
| P4 | 4 | 6 | pickup zone | 2.1 s / 4.6 s | 23,347 |
| K2 | 4 | 4 | round-robin | 5.9 s / 8.0 s | 35,917 |

- **One partition cannot keep up.** Beyond one partition, the differences are within run-to-run noise, because Stage 2's global state runs serially on the Spark driver.
- **Six consumers on four partitions** leave two consumers idle, since a partition is read by only one consumer.
- **Rate sweep:** 1K / 12K / 30K events/s gives p50 latency of 1.9 / 4.5 / 16.6 s. Sketch accuracy does not change with rate. Rate only affects how many events arrive too late for their window.

## Fault tolerance

Stage 2 was killed with `kill -9` at 2,000 events/s and kept down for 10 s. On restart it resumed from Spark's Kafka-offset checkpoint and its own state snapshot. Lag drained in about 8 s, and the count stayed exact: 203,987 sent − 2,044 rejected − 743 late = **201,200 processed**. Output is at-least-once, and the final consumer de-duplicates reports by `report_id`.

## Running it

```bash
brew install kafka openjdk@17 python@3.12
./run_all.sh          # venv + Kafka + default experiment (~5 min)
./run_all.sh suite    # all experiments (~40 min)
.venv/bin/python scripts/run_experiment.py --run-id P3 --partitions 4 --consumers 4 --rate 12000
```

Parameters are in `config.yaml` and can be overridden with `--set key=value`. Results are written to `results/experiment_summary.csv`, `results/results.jsonl` and `runs/<run_id>/` (logs and producer/stage statistics). The full write-up, including event-time and lateness handling and known limitations, is in [DETAILS.md](DETAILS.md).

**Tech:** Apache Kafka (KRaft) · PySpark 3.5 Structured Streaming · confluent-kafka · Python
