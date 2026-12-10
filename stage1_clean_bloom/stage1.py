"""Stage 1 - taxi.raw -> taxi.clean   (Spark Structured Streaming, micro-batches)

Parallel part (executors / task slots): JSON parsing, validation and enrichment in Spark SQL.
Sequential part (driver): Bloom-filter membership test + exact ground-truth set on event_id,
which need ONE global view of all event_ids; the cleaned events are then written to taxi.clean.

Added fields:  route_key, trip_duration_min, slow_trip_bit, bloom_seen_before, stage1_ts_ms
Extra fields (documented in README): exact_seen_before (ground truth for the Bloom evaluation), event_epoch_s.
A Bloom "seen before" flag NEVER drops an event - it only marks it.
"""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import numpy as np
from confluent_kafka import Producer

from common.config import stage_args
from common.kafka_utils import LagProbe
from common.sketches import BloomFilter
from common.spark_utils import build_spark, read_kafka, JsonlLog, mark


def main():
    args, cfg, run_dir = stage_args("stage 1: clean + enrich + bloom")
    spark = build_spark("stage1-clean-bloom", int(cfg["consumers"]))
    from pyspark.sql import functions as F, types as T

    raw_schema = T.StructType([
        T.StructField("event_id", T.StringType()), T.StructField("event_time", T.StringType()),
        T.StructField("dropoff_time", T.StringType()), T.StructField("pickup_zone", T.IntegerType()),
        T.StructField("dropoff_zone", T.IntegerType()), T.StructField("trip_distance", T.DoubleType()),
        T.StructField("fare_amount", T.DoubleType()), T.StructField("passenger_count", T.IntegerType()),
        T.StructField("payment_type", T.IntegerType()), T.StructField("producer_ts_ms", T.LongType())])

    bloom = BloomFilter(int(cfg["bloom_expected_items"]), float(cfg["bloom_false_positive_target"]))
    exact_seen = set()                                    # ground truth: every event_id seen so far
    out_topic = cfg["topics"]["clean"]
    P = int(cfg["partitions"])
    use_key = cfg["key_mode"] == "pickup_zone"
    max_min = float(cfg["max_trip_minutes"])
    max_dist, max_fare = float(cfg["max_trip_distance"]), float(cfg["max_fare"])
    producer = Producer({"bootstrap.servers": cfg["kafka_bootstrap"], "linger.ms": 5, "batch.num.messages": 10000,
                         "queue.buffering.max.messages": 500000, "acks": 1})
    lag_raw = LagProbe(cfg, cfg["topics"]["raw"])
    log = JsonlLog(os.path.join(run_dir, "stage1_batches.jsonl"))
    totals = {"in": 0, "out": 0, "rejected": 0, "bloom_fp": 0, "bloom_fn": 0, "bloom_tp": 0, "bloom_tn": 0}
    rr = [0]
    fp_examples = []
    consumed_next = {}                               # partition -> next offset to read

    def process(batch_df, batch_id):
        t_start = time.time()
        # ---- parallel: parse / validate / enrich in Spark ----
        parsed = (batch_df.select("partition", "offset", F.col("value").cast("string").alias("v"))
                  .select("partition", "offset", F.from_json("v", raw_schema).alias("e"))
                  .select("partition", "offset", "e.*"))
        pk = F.to_timestamp("event_time")
        dr = F.to_timestamp("dropoff_time")
        enriched = (parsed
                    .withColumn("event_epoch_s", pk.cast("long"))
                    .withColumn("trip_duration_min", (dr.cast("long") - pk.cast("long")) / 60.0)
                    .withColumn("valid", F.col("event_id").isNotNull() & pk.isNotNull() & dr.isNotNull()
                                & F.col("pickup_zone").between(1, 265) & F.col("dropoff_zone").between(1, 265)
                                & F.col("fare_amount").between(0, max_fare) & F.col("trip_distance").between(0, max_dist)
                                & (F.col("trip_duration_min") >= 0) & (F.col("trip_duration_min") <= max_min)
                                & F.col("producer_ts_ms").isNotNull())
                    .withColumn("route_key", F.concat_ws("-", F.col("pickup_zone"), F.col("dropoff_zone")))
                    .withColumn("slow_trip_bit", (F.col("trip_duration_min") > 30).cast("int")))
        pdf = enriched.toPandas()
        n_in = len(pdf)
        if n_in == 0:
            return
        # arrival order across partitions is not defined by Kafka -> use (offset, partition) as a stable order
        pdf = pdf.sort_values(["offset", "partition"], kind="stable")
        for k, v in pdf.groupby("partition")["offset"].max().items():     # incl. rejected rows
            consumed_next[int(k)] = max(consumed_next.get(int(k), 0), int(v) + 1)
        valid = pdf["valid"].to_numpy(dtype=bool)
        pdf = pdf[valid]
        n_rej = n_in - len(pdf)

        # ---- sequential: global Bloom filter + exact ground truth ----
        ids = pdf["event_id"].tolist()
        n = len(ids)
        bloom_flag = np.zeros(n, dtype=np.int8)
        exact_flag = np.zeros(n, dtype=np.int8)
        chk = bloom.check_and_add
        for i, eid in enumerate(ids):
            b = chk(eid)
            e = eid in exact_seen
            if not e:
                exact_seen.add(eid)
            bloom_flag[i] = b
            exact_flag[i] = e
            if b and not e and len(fp_examples) < 5:
                fp_examples.append(eid)
        tp = int(((bloom_flag == 1) & (exact_flag == 1)).sum())
        fp = int(((bloom_flag == 1) & (exact_flag == 0)).sum())
        fn = int(((bloom_flag == 0) & (exact_flag == 1)).sum())
        tn = int(((bloom_flag == 0) & (exact_flag == 0)).sum())
        totals["bloom_tp"] += tp; totals["bloom_fp"] += fp; totals["bloom_fn"] += fn; totals["bloom_tn"] += tn

        now_ms = int(time.time() * 1000)
        pdf = pdf.assign(bloom_seen_before=bloom_flag.astype(int), exact_seen_before=exact_flag.astype(int),
                         stage1_ts_ms=now_ms)
        cols = ["event_id", "event_time", "dropoff_time", "pickup_zone", "dropoff_zone", "trip_distance",
                "fare_amount", "passenger_count", "payment_type", "producer_ts_ms", "route_key", "trip_duration_min",
                "slow_trip_bit", "bloom_seen_before", "exact_seen_before", "event_epoch_s", "stage1_ts_ms"]
        out = pdf[cols].copy()
        out["trip_duration_min"] = out["trip_duration_min"].round(3)
        lines = out.to_json(orient="records", lines=True).split("\n")
        zones = out["pickup_zone"].tolist()
        for line, z in zip(lines, zones):
            if not line:
                continue
            while True:
                try:
                    if use_key:
                        producer.produce(out_topic, line, key=str(z))
                    else:
                        producer.produce(out_topic, line, partition=rr[0] % P)
                        rr[0] += 1
                    break
                except BufferError:
                    producer.poll(0.05)
            producer.poll(0)
        producer.flush()

        # ---- consumer lag of taxi.raw: log-end offset minus next offset to read ----
        lag, per = lag_raw.lag(consumed_next)
        t_end = time.time()
        totals["in"] += n_in; totals["out"] += n; totals["rejected"] += n_rej
        log.write({"batch_id": batch_id, "ts_ms": int(t_end * 1000), "start_ms": int(t_start * 1000),
                   "rows_in": n_in, "rows_out": n, "rejected": n_rej, "proc_ms": int((t_end - t_start) * 1000),
                   "lag_raw": lag, "lag_per_partition": per, "bloom": {"tp": tp, "fp": fp, "fn": fn, "tn": tn},
                   "totals": dict(totals), "bloom_params": bloom.params(), "fp_examples": fp_examples[:3]})

    stream = read_kafka(spark, cfg, cfg["topics"]["raw"], f"stage1-{args.run_id}")
    q = (stream.writeStream.foreachBatch(process)
         .option("checkpointLocation", os.path.join(run_dir, "ckpt_stage1"))
         .trigger(processingTime=f"{int(cfg['trigger_seconds'])} seconds").start())
    mark(run_dir, "stage1.ready")
    print(f"[stage1] started: local[{cfg['consumers']}], key_mode={cfg['key_mode']}, bloom m={bloom.m} k={bloom.k}", flush=True)
    try:
        q.awaitTermination()
    except KeyboardInterrupt:
        q.stop()


if __name__ == "__main__":
    main()
