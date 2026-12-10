# Real-Time Taxi Stream Analytics: Kafka + Spark Structured Streaming + streaming algorithms + LSH

![architecture](architecture.png)

Every stage after the producer reads one Kafka topic and writes the next one:
`producer → taxi.raw → Stage 1 → taxi.clean → {Stage 2 → taxi.metrics, Stage 3 → taxi.lsh} → final consumer → results.jsonl`.
Nothing reads the taxi file except the producer.

## 1. Run it

Prerequisites (macOS): `brew install kafka openjdk@17 python@3.12`. **Docker is not needed.** Kafka runs natively as one KRaft broker.

```bash
./run_all.sh            # creates .venv, starts Kafka, runs the DEFAULT experiment (~5 min), writes results/
./run_all.sh suite      # additionally every experiment of the assignment (~40 min)
```

What `run_all.sh` does (each step can be run by hand):

| Step | Command |
|---|---|
| start Kafka | `scripts/kafka_start.sh` (stop: `scripts/kafka_stop.sh`) |
| create topics | `scripts/run_experiment.py` recreates `taxi.raw`/`taxi.clean` (partitions from config) and `taxi.metrics`/`taxi.lsh` (1 partition) before every run |
| stages | `final_consumer/final_consumer.py`, `stage3_lsh/stage3.py`, `stage2_stream_analytics/stage2.py`, `stage1_clean_bloom/stage1.py`, then `producer/producer.py` (all take `--config --run-id --run-dir`) |
| one experiment | `.venv/bin/python scripts/run_experiment.py --run-id P3 --partitions 4 --consumers 4 --rate 12000` |
| restart test | `... --run-id restart --rate 2000 --restart-stage2 --restart-at 0.4 --restart-down-sec 10` |
| TA: change anything | edit `config.yaml` or pass `--set key=value` (e.g. `--set producer_rate=5000 --set dgim_queries=[500,2000]`) |
| TA: LSH window | `.venv/bin/python scripts/show_lsh_window.py default` prints candidate pairs with exact Jaccard |

`config.yaml` holds all parameters; the source data path is `data_file` (set it to your parquet). Outputs: `results/results.jsonl` (all runs, `run_id` field), `results/experiment_summary.csv` (one row per run), `runs/<run_id>/` (config copy, logs, per-run results, producer/stage statistics).

## 2. Technology and why

**Spark Structured Streaming 3.5 (PySpark, local mode)** reading and writing Kafka, chosen because it is on the approved list and runs on a laptop with Python. Each stage is a micro-batch query (1 s trigger, Kafka offsets in Spark checkpoints). Parsing, validation and enrichment run in Spark SQL on the task slots (`local[N]`; N = "parallel consumers"). The Bloom filter, sketches, DGIM and LSH keep **global state on the driver** in `foreachBatch`. Results are published with a confluent-kafka producer. Consequence: Spark never shuffles by `pickup_zone` (K1 and K2 need no repartition), but the single-threaded driver is the throughput limit for Stage 2. The measurements in §4 show this.
Additions to the specified schema (needed, documented): `dropoff_time` in `taxi.raw` (Stage 1 needs it for `trip_duration_min`); `exact_seen_before` and `event_epoch_s` in `taxi.clean` (ground truth for the Bloom evaluation downstream; epoch for windows).

**Machine:** Apple M5, 10 cores, 16 GB RAM, macOS 26.5.1, no Docker/WSL/cloud for the final series (Kafka 4.3.1 via Homebrew, Java 17, Python 3.12, one broker). Earlier runs (`default`, `R-low`, `restart`, `bloom-small`, `dgim-r2`, the `*-4k` series) used a Docker Kafka container. Same code, but Docker's VM pushed the laptop into swap. A first copy of P1–P4/K2/R-high measured under swap was discarded (`runs/_contaminated/`) and the series was rerun on native Kafka.

## 3. Algorithms (Task 2, 3): default run, 200,000 trips at 1000 ev/s (`default`)

Data: yellow taxi Jan 2026, 200k trips from 2026-01-12 00:00 (≈41 h of event time, ≈5k trips per 60-min window). Stage 1 rejects invalid rows (≈1%: negative fare/duration, corrupt distances up to 116,656 miles, etc.).

| Item | Result |
|---|---|
| **Bloom** (m=1,917,012 bits, k=7, 197,991 ids inserted) | observed FP rate **0.149%** (295 false positives) · FN rate **0.0%**. FP example: `2026-01-row-00980520`. Undersized filter (`bloom-small`, 20k expected items): FP rate 11.8% (7,013 FPs). Events are only flagged, never dropped. |
| **Reservoir** mean fare error (k=100 / 1,000 / 10,000) | 0.96% / 0.71% / 0.40% · mean distance error 12.2% / 1.0% / 1.04% (k=10,000 is 5% of the stream). Single random samples: the k=100 error varies a lot between runs (an earlier run gave 8.4%), so the ordering 100 > 1,000 > 10,000 holds on average, not in every run. |
| **Event vs entity sampling** ("diverse pickup zone" ≥10 distinct drop-offs, budget 1,000 events per window, 31 windows with >2,000 events) | event sampling: mean signed error **−7.3 pp** (always too low), std 5.1 pp, RMSE 8.9. Entity sampling (hash sample of zones, all their events): +4.5 pp, std 5.6 pp, RMSE **7.2**. Entity sampling is somewhat better but not decisive: with 1,000 events it keeps only ≈13 zones, so its error is variance, while event sampling's error is a systematic bias (the number of distinct drop-offs per zone is not a linear statistic: a sample of events misses most distinct values). A larger budget helps entity sampling; more events cannot remove event sampling's bias. |
| **HyperLogLog** (p=12, 4,096 registers, 4 KB; theoretical std err 1.6%) | distinct `route_key` per window: mean error **0.91%**, max 2.9%. Exact set ≈ 180–205 KB per dense window vs 4 KB for the sketch. |
| **DGIM** (N=10,000, r=8 buckets/size) | error of the ones-count in the last 1,000 / 5,000 / 10,000 events: mean **2.4% / 2.4% / 2.2%**, 54 buckets stored. Classic r=2 (`dgim-r2`): 7.5% error, 15 buckets. More buckets per size means a smaller error and more memory. |
| **LSH**, 43 windows, active zone = ≥20 trips, J ≥ 0.5, 100 hashes | **20×5** (default): recall **0.55**, candidate reduction **89%**, 2.2 ms. **50×2**: recall 1.00, reduction only 10%, 4.7 ms. **10×10**: recall 0.03, reduction 99.6%, 1.8 ms. All-pairs exact: 1.7 ms. |

LSH trade-off: the S-curve threshold (1/b)^(1/r) is ≈0.55 for 20×5, so pairs with J just above 0.5 are found only about half the time (recall 0.55). 50×2 finds every pair but almost every pair becomes a candidate (little savings). 10×10 almost never produces candidates. **Honest note:** at ≈50–60 active zones per window (≤1,800 pairs) exact all-pairs Jaccard (1.7 ms) is as fast as LSH (2.2 ms). LSH only pays off with many more entities than 250 zones.

## 4. Kafka experiments (Task 4): 200k trips, 4 partitions unless stated, 12,000 ev/s

Stage rates in ev/s: "avg" = until 95% of the events are processed; "cap" = busy-batch capacity (rows / batch time). Latency = Stage 2 publish time − `producer_ts_ms` (per event, p50/p95). Lag = max Kafka lag of `taxi.raw` / `taxi.clean`.

| Run | Part. | Consumers | Key | Produced/s | Stage 1 avg/cap | Stage 2 avg/cap | p50 / p95 ms | max lag raw / clean | skew (busiest part.) |
|---|---|---|---|---|---|---|---|---|---|
| P1 | 1 | 1 | pickup_zone | 11,999 | 9,041 / 11,804 | 9,357 / 14,656 | 11,750 / 14,620 | 86,922 / 49,511 | 1.00 |
| P2 | 4 | 1 | pickup_zone | 11,999 | 11,835 / 24,111 | 12,422 / 17,939 | 2,445 / 5,148 | 12,965 / 26,191 | 0.306 |
| P3 (=K1) | 4 | 4 | pickup_zone | 11,990 | 12,149 / 20,132 | 13,831 / 21,518 | 4,481 / 7,985 | 34,931 / 37,082 | 0.306 |
| P3-repeat | 4 | 4 | pickup_zone | 11,990 | n/a | 12,711 / 31,406 | 2,040 / 4,521 | n/a / 35,655 | 0.306 |
| P4 | 4 | 6 | pickup_zone | 11,991 | 11,935 / 28,618 | 12,637 / 25,800 | 2,140 / 4,598 | 23,347 / 24,537 | 0.306 |
| K2 | 4 | 4 | none (round-robin) | 11,974 | 10,490 / 16,686 | 9,742 / 18,395 | 5,878 / 7,962 | 35,917 / 30,083 | 0.250 |

* **P1 vs the rest:** with 1 partition and 1 slot the pipeline can no longer keep up with 12,000 ev/s (lag 87k, p50 11.7 s). Only P1 is clearly different.
* **P2 vs P3 (4 partitions, 1 vs 4 consumers) and P4:** within run-to-run noise these are the same. P3 and its repeat differ by 2× in p50 (4.5 s vs 2.0 s) at identical settings, so differences of that size are noise. More partitions plus more slots did **not** measurably raise throughput here, because Stage 2 (and the Bloom test of Stage 1) run serially on the driver. Spark only parallelises parsing/validation, which is cheap. Partitions are not automatically better: they would pay off if the per-event work were parallel.
* **Why 6 consumers ≠ more than 4:** in a Kafka consumer group one partition is read by at most one consumer, so with 4 partitions 2 of the 6 consumers would sit idle. In Spark, each micro-batch has 4 read tasks (one per partition) and the other 2 `local[6]` slots have nothing to run. P4 ≈ P3 confirms this.
* **K1 vs K2:** round-robin gives perfectly even partitions (skew 0.250 vs 0.306 for `pickup_zone`, because busy zones such as Midtown/airports make one partition heavier). Throughput was similar, with K2 somewhat slower in this single run (not distinguishable from noise). No repartition/shuffle was needed in either case because the state lives on the driver, not in keyed Spark state. Trade-off: the key keeps all trips of a zone in one partition, in order (needed if you keep per-zone state in the executors) but creates a hot partition. Round-robin balances the load but loses per-zone locality/order.

**Producer-rate experiment** (4 partitions, 4 consumers, K1): "medium" = P3, which is just below the busy-batch capacity (≈20k ev/s) but at the limit of the whole pipeline.

| Rate | Produced/s | Processed/s (Stage 2) | p50 ms | p95 ms | max lag (raw / clean) | HLL err (mean) | DGIM err (k=5000, mean) | LSH recall (20×5) | late dropped |
|---|---|---|---|---|---|---|---|---|---|
| Low (`R-low`) | 1,000 | 999 | 1,936 | 3,697 | 2,269 / 2,682 | 0.91% | 2.2% | 0.553 | 248 |
| Medium (P3) | 11,990 | 13,831 | 4,481 | 7,985 | 34,931 / 37,082 | 0.91% | 2.5% | 0.537 | 19,807 (P3-repeat: 5,764) |
| High (`R-high`) | 29,940 | 9,392 | 16,621 | 19,075 | 140,921 / 49,542 | 0.88% | 4.4% | 0.575 | 16,239 |

Below capacity (`R-low`; also the `*-4k` series at 4,000 ev/s) everything keeps up and P1…P4/K2 are identical. At High the producer outruns the pipeline (lag 141k, p50 16.6 s) and 8% of the unique events are discarded as late. The HLL, DGIM and LSH errors **do not depend on the rate** (HLL 0.9% in all runs). DGIM at High is somewhat higher (4.4% vs 2.2–2.5%); I did not investigate why (single run). **Quality changes only through the lateness mechanism:** the 20 s wall-clock delay of delayed events equals 20 s × rate events, i.e. several event-hours at high rates, so at 12k–30k ev/s many delayed events arrive after their window closed and are dropped (and the sampling/HLL results then describe fewer events). A slower consumer causes lag and latency, not sketch errors.

## 5. Event time and restart (Task 5)

**Late events.** Windows are 60-minute event-time tumbling windows; watermark = max event time seen − **300 min** allowed lateness. The lateness is in event time because the replay is accelerated: at 1000 ev/s, 20 s of wall-clock delay ≈ 20,000 events ≈ 4.3 hours of event time. Events whose window is still open are included even if out of order; events for an already closed window are discarded and counted. Example (default run, `event_time` object in `results.jsonl`): `2026-01-row-02967001`, event time 01:00:57, arrived when the stream was at 06:57:40, **356.7 min behind: included** in its still-open window 01:00. `2026-01-row-00910563` (00:31:35) arrived after the watermark (01:18:12) closed window 00:00: **discarded**. Result: 248 late drops of 3,902 delayed events at 1000 ev/s.

**Restart** (`restart` run, 2,000 ev/s): Stage 2 was killed with `kill -9` at 82,805 produced events (79,194 processed, lag 1,975, Spark batch 39), left down for 10 s, and restarted with the same checkpoint and state directory. Lag grew to 23,974 during the outage (33,673 when Spark came back, 6 s after the restart command) and was drained within ≈8 s (lag < 200). Spark resumed from the checkpointed Kafka offsets. Application state (sketches, windows, DGIM, reservoirs, counters) was restored from the snapshot written after each batch (`state_restored: last_batch_id 39, events_processed 79194`). The final count is exactly consistent: 203,987 sent − 2,044 rejected by Stage 1 − 743 late = **201,200** processed, so no event was lost or counted twice. **Duplicates:** output is at-least-once. The state snapshot carries the Spark batch id, so a replayed batch is skipped (`replayed_batch_skipped`), but a report already published before the crash would be published again; the final consumer de-duplicates by `report_id`. In this run the kill landed between batches, so no replay happened and 0 duplicate reports were seen. The mechanism exists but was not triggered.

## 6. Known limitations

* Stage 2/3 state is global on the driver, so throughput is limited by one Python thread (≈13–20k ev/s on this machine), and partitions/consumers show little benefit above P1. Stage 1's Bloom filter state and Stage 3's state are not recovered after a crash (only Stage 2 has snapshots).
* Run-to-run noise is large (single runs, P3 vs P3-repeat); no confidence intervals. The laptop also ran other applications. Throughput "avg" excludes the last 5% of events (delayed tail).
* Latency includes two micro-batch waits (≈2 s at low load) because each stage is a 1 s micro-batch.
* The lateness policy (300 min) was chosen for the replay speed; it is not a production setting.
* LSH has no advantage over exact all-pairs at ~50 active entities (see §3). `-4k`, `default`, `R-low`, `restart`, `bloom-small`, `dgim-r2` used Docker-hosted Kafka (same code).
