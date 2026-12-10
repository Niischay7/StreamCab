"""Producer: replays a taxi segment into taxi.raw at a controllable rate.

* reads the parquet, maps columns to the assignment names, drops rows with missing zones / invalid timestamps
* sorts by pickup time, keeps a stable event_id from the original row number
* key = pickup_zone (K1) or explicit round-robin over partitions (K2, key_mode: none)
* re-sends ~duplicate_rate of the events with the SAME event_id
* delays ~delayed_event_rate of the events by 1..max_delay_seconds (wall clock) -> out-of-order stream
* measures the ACTUAL produced events/second and writes producer_stats.json
"""
import heapq
import json
import os
import random
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pandas as pd
from confluent_kafka import Producer

from common.config import stage_args


def load_segment(cfg):
    df = pd.read_parquet(cfg["data_file"], columns=[
        "tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID",
        "trip_distance", "fare_amount", "passenger_count", "payment_type"])
    df["row"] = range(len(df))                                   # stable row number in the source file
    df = df.rename(columns={"tpep_pickup_datetime": "pickup_datetime", "tpep_dropoff_datetime": "dropoff_datetime"})
    # assignment 2.1: remove rows with missing zones or invalid timestamps
    df = df.dropna(subset=["PULocationID", "DOLocationID", "pickup_datetime", "dropoff_datetime"])
    df = df[df.pickup_datetime >= pd.Timestamp(cfg["segment_start"])]
    df = df.sort_values(["pickup_datetime", "row"], kind="stable").head(int(cfg["max_events"]))
    df["passenger_count"] = df["passenger_count"].fillna(0).astype(int)
    df["payment_type"] = df["payment_type"].fillna(0).astype(int)
    return df.reset_index(drop=True)


def main():
    args, cfg, run_dir = stage_args("taxi producer")
    topic = cfg["topics"]["raw"]
    P = int(cfg["partitions"])
    rate = float(cfg["producer_rate"])
    rnd = random.Random(42)

    t0 = time.time()
    df = load_segment(cfg)
    N = len(df)
    print(f"[producer] segment: {N} trips {df.pickup_datetime.min()} -> {df.pickup_datetime.max()} "
          f"(loaded in {time.time()-t0:.1f}s), target {rate:.0f} ev/s, key_mode={cfg['key_mode']}", flush=True)

    # pre-compute the static parts of every message (everything except producer_ts_ms)
    pickups = df.pickup_datetime.dt.strftime("%Y-%m-%dT%H:%M:%S").tolist()
    dropoffs = df.dropoff_datetime.dt.strftime("%Y-%m-%dT%H:%M:%S").tolist()
    rows = df["row"].tolist()
    pz = df.PULocationID.astype(int).tolist()
    dz = df.DOLocationID.astype(int).tolist()
    dist = df.trip_distance.tolist()
    fare = df.fare_amount.tolist()
    pc = df.passenger_count.tolist()
    pt = df.payment_type.tolist()

    prefix = []
    for i in range(N):
        prefix.append('{"event_id":"2026-01-row-%08d","event_time":"%s","dropoff_time":"%s","pickup_zone":%d,'
                      '"dropoff_zone":%d,"trip_distance":%s,"fare_amount":%s,"passenger_count":%d,"payment_type":%d,'
                      '"producer_ts_ms":' % (rows[i], pickups[i], dropoffs[i], pz[i], dz[i], repr(dist[i]),
                                              repr(fare[i]), pc[i], pt[i]))
    eid = ["2026-01-row-%08d" % r for r in rows]

    producer = Producer({"bootstrap.servers": cfg["kafka_bootstrap"], "linger.ms": 5, "batch.num.messages": 10000,
                         "queue.buffering.max.messages": 500000, "acks": 1})
    use_key = cfg["key_mode"] == "pickup_zone"
    part_counts = {}
    delivered = [0]
    errors = [0]

    def on_delivery(err, msg):
        if err is not None:
            errors[0] += 1
            return
        delivered[0] += 1
        p = msg.partition()
        part_counts[p] = part_counts.get(p, 0) + 1

    rr = [0]
    sent = [0]

    def send(i):
        payload = prefix[i] + str(int(time.time() * 1000)) + "}"
        while True:
            try:
                if use_key:
                    producer.produce(topic, payload, key=str(pz[i]), on_delivery=on_delivery)
                else:
                    producer.produce(topic, payload, partition=rr[0] % P, on_delivery=on_delivery)
                    rr[0] += 1
                break
            except BufferError:
                producer.poll(0.05)
        sent[0] += 1

    held = []                       # heap of (release_wall_time, seq, index, kind)
    seq = 0
    dup_sent = delayed_sent = 0
    delayed_examples, dup_examples = [], []
    max_delay = float(cfg["max_delay_seconds"])
    dup_rate, delay_rate = float(cfg["duplicate_rate"]), float(cfg["delayed_event_rate"])

    start = time.perf_counter()
    start_wall = time.time()
    next_i = 0
    main_done = None                # (elapsed, messages) when the last unique event of the source was emitted
    last_print = start
    progress_path = os.path.join(run_dir, "producer_progress.json")
    while next_i < N or held:
        now = time.perf_counter()
        due = int((now - start) * rate) - sent[0]
        if next_i >= N:
            due = max(due, 1)                                 # source exhausted: just drain the held events
        if due <= 0:
            producer.poll(0)
            time.sleep(0.0005)
            continue
        due = min(due, 5000)
        if next_i >= N and main_done is None:
            main_done = (time.time() - start_wall, sent[0])
        for _ in range(due):
            wall = time.time()
            while held and held[0][0] <= wall:                # release delayed / duplicate events that are due
                _, _, hi, kind = heapq.heappop(held)
                send(hi)
                if kind == "delay":
                    delayed_sent += 1
                else:
                    dup_sent += 1
            if next_i < N:
                i = next_i
                next_i += 1
                if rnd.random() < delay_rate:                 # hold the event back 1..max_delay seconds
                    d = rnd.uniform(1.0, max_delay)
                    seq += 1
                    heapq.heappush(held, (time.time() + d, seq, i, "delay"))
                    if len(delayed_examples) < 20:
                        delayed_examples.append({"event_id": eid[i], "event_time": pickups[i], "delay_s": round(d, 2)})
                else:
                    send(i)
                    if rnd.random() < dup_rate:               # deliberate duplicate: same event_id, resent shortly after
                        seq += 1
                        d = rnd.uniform(0.2, 2.0)
                        heapq.heappush(held, (time.time() + d, seq, i, "dup"))
                        if len(dup_examples) < 20:
                            dup_examples.append({"event_id": eid[i], "resend_after_s": round(d, 2)})
            else:
                if not held:
                    break
                time.sleep(0.01)                              # wait for the remaining held events
                break
        producer.poll(0)
        if now - last_print > 2:
            last_print = now
            el = time.time() - start_wall
            with open(progress_path, "w") as f:
                json.dump({"sent": sent[0], "unique_done": next_i, "total_unique": N, "elapsed_s": round(el, 2),
                           "eps": round(sent[0] / el, 1)}, f)
            print(f"[producer] {next_i}/{N} unique, sent {sent[0]} ({sent[0]/el:.0f} ev/s actual)", flush=True)

    producer.flush()
    elapsed = time.time() - start_wall
    main_el, main_sent = main_done or (elapsed, sent[0])
    stats = {
        "requested_rate": rate, "unique_events": N, "messages_sent": sent[0], "delivered": delivered[0],
        "delivery_errors": errors[0], "elapsed_s": round(elapsed, 3), "main_phase_elapsed_s": round(main_el, 3),
        "actual_eps": round(main_sent / main_el, 1),     # measured over the main emission phase (excl. drain of held events)
        "actual_eps_incl_drain": round(sent[0] / elapsed, 1),
        "duplicates_sent": dup_sent, "delayed_sent": delayed_sent, "key_mode": cfg["key_mode"],
        "partitions": P, "partition_counts": {str(k): v for k, v in sorted(part_counts.items())},
        "event_time_start": pickups[0], "event_time_end": pickups[-1],
        "delayed_examples": delayed_examples, "duplicate_examples": dup_examples,
    }
    tot = sum(part_counts.values()) or 1
    stats["partition_skew_busiest_fraction"] = round(max(part_counts.values()) / tot, 4)
    with open(os.path.join(run_dir, "producer_stats.json"), "w") as f:
        json.dump(stats, f, indent=2)
    with open(progress_path, "w") as f:
        json.dump({"sent": sent[0], "unique_done": N, "total_unique": N, "elapsed_s": round(elapsed, 2),
                   "eps": stats["actual_eps"], "done": True}, f)
    print(f"[producer] DONE sent={sent[0]} in {elapsed:.1f}s -> {stats['actual_eps']} ev/s actual "
          f"(requested {rate:.0f}); dup={dup_sent} delayed={delayed_sent} skew={stats['partition_skew_busiest_fraction']}",
          flush=True)


if __name__ == "__main__":
    main()
