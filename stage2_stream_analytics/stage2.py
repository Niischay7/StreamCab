"""Stage 2 - taxi.clean -> taxi.metrics   (Spark Structured Streaming + driver-side sketches)

Per micro-batch (parsed in parallel by Spark, then applied in arrival order on the driver):
  * Bloom evaluation   : tallies of bloom_seen_before vs the exact ground truth carried by Stage 1
  * Reservoir sampling : k = 100 / 1000 / 10000, mean fare + mean distance vs exact running mean
  * Event vs entity sampling inside every 60-min event-time window ("diverse pickup zone" fraction)
  * HyperLogLog        : distinct route_key per window vs exact set
  * DGIM               : ones among the last 1000 / 5000 / 10000 slow_trip_bits vs exact
  * performance        : producer/stage eps, consumer lag, end-to-end latency p50/p95
Event time: tumbling windows, watermark = max(event_time) - allowed_lateness; events whose window is already
closed are discarded and counted (late_dropped), out-of-order events of open windows are included.
Recovery: the whole sketch state is pickled after every batch together with the Spark batch id; after a crash Spark
replays the last uncommitted batch from its checkpoint and the batch id check makes the state update idempotent.
"""
import math
import os
import pickle
import random
import sys
import threading
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import numpy as np
from confluent_kafka import Producer
import json

from common.config import stage_args
from common.kafka_utils import LagProbe
from common.sketches import DGIM, HyperLogLog, Reservoir, splitmix64
from common.spark_utils import build_spark, read_kafka, JsonlLog, mark


def iso(epoch_s):
    return datetime.fromtimestamp(epoch_s, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


ZONE_HASH = {z: int(splitmix64(np.array([z], dtype=np.uint64))[0]) for z in range(0, 300)}


class EntitySampler:
    """Deterministic hash sample of pickup zones with a hard budget of `budget` stored events.
    All events of an admitted zone are kept.  When the budget is exceeded the zone with the LARGEST hash is
    evicted and the admission threshold is lowered to its hash (bottom-k style), so the sample is always
    'the zones with the smallest hashes that fit in the budget'."""

    def __init__(self, budget):
        self.budget = budget
        self.thr = 1 << 64
        self.zones = {}          # zone -> [n_events, set(dropoffs)]
        self.stored = 0

    def add(self, z, d):
        h = ZONE_HASH[z]
        if h >= self.thr:
            return
        e = self.zones.get(z)
        if e is None:
            e = self.zones[z] = [0, set()]
        e[0] += 1
        e[1].add(d)
        self.stored += 1
        while self.stored > self.budget and self.zones:
            worst = max(self.zones, key=ZONE_HASH.__getitem__)
            self.stored -= self.zones[worst][0]
            self.thr = ZONE_HASH[worst]
            del self.zones[worst]


class WindowState:
    def __init__(self, start, cfg):
        self.start = start
        self.n = 0
        self.routes = set()
        self.hll = HyperLogLog(int(cfg["hll_precision"]))
        self.zone_dests = {}                      # exact: pickup zone -> set of drop-off zones
        self.budget = int(cfg["sampling_budget_events"])
        self.ev_sample = []                       # event sampling: reservoir of (zone, dropoff) of size budget
        self.ev_rng = random.Random(start)
        self.entity = EntitySampler(self.budget)


class State:
    def __init__(self, cfg):
        self.cfg = cfg
        self.last_batch_id = -1
        self.events = 0
        self.tp = self.fp = self.fn = self.tn = 0
        self.fp_examples = []
        self.res = {int(k): Reservoir(int(k), seed=int(k)) for k in cfg["reservoir_sizes"]}
        self.dgim = DGIM(int(cfg["dgim_max_window"]), int(cfg["dgim_r"]))
        self.windows = {}
        self.closed = set()
        self.max_epoch = None
        self.ooo_included = 0
        self.behind_gt_5min = 0
        self.late_dropped = 0
        self.ooo_example = None
        self.drop_example = None
        self.part_counts = {}
        self.consumed_next = {}
        self.report_seq = 0


def bloom_sizes(cfg):
    n, p = int(cfg["bloom_expected_items"]), float(cfg["bloom_false_positive_target"])
    m = int(math.ceil(-n * math.log(p) / (math.log(2) ** 2)))
    return m, max(1, int(round(m / n * math.log(2))))


def diverse_from_zone_sets(zsets, thr):
    z = len(zsets)
    if z == 0:
        return None, 0, 0
    d = sum(1 for s in zsets if len(s) >= thr)
    return d / z, z, d


def main():
    args, cfg, run_dir = stage_args("stage 2: streaming analytics")
    run_id = args.run_id
    spark = build_spark("stage2-analytics", int(cfg["consumers"]))
    from pyspark.sql import functions as F, types as T

    clean_schema = T.StructType([
        T.StructField("event_id", T.StringType()), T.StructField("event_time", T.StringType()),
        T.StructField("pickup_zone", T.IntegerType()), T.StructField("dropoff_zone", T.IntegerType()),
        T.StructField("trip_distance", T.DoubleType()), T.StructField("fare_amount", T.DoubleType()),
        T.StructField("producer_ts_ms", T.LongType()), T.StructField("slow_trip_bit", T.IntegerType()),
        T.StructField("bloom_seen_before", T.IntegerType()), T.StructField("exact_seen_before", T.IntegerType()),
        T.StructField("event_epoch_s", T.LongType()), T.StructField("stage1_ts_ms", T.LongType())])

    W = int(cfg["window_minutes"]) * 60
    lateness = int(cfg["allowed_lateness_minutes"]) * 60
    div_thr = int(cfg["diverse_min_dropoffs"])
    state_dir = os.path.join(run_dir, "state")
    os.makedirs(state_dir, exist_ok=True)
    snap_path = os.path.join(state_dir, "stage2.pkl")
    events_log = JsonlLog(os.path.join(run_dir, "stage2_events.jsonl"))
    batch_log = JsonlLog(os.path.join(run_dir, "stage2_batches.jsonl"))
    lat_file = open(os.path.join(run_dir, "latencies.f32"), "ab")
    out_topic = cfg["topics"]["metrics"]
    producer = Producer({"bootstrap.servers": cfg["kafka_bootstrap"], "linger.ms": 5, "acks": 1})
    lag_probe = LagProbe(cfg, cfg["topics"]["clean"])
    lock = threading.Lock()
    bm, bk = bloom_sizes(cfg)

    if os.path.exists(snap_path):
        with open(snap_path, "rb") as f:
            st = pickle.load(f)
        st.cfg = cfg
        events_log.write({"ts": time.time(), "event": "state_restored", "last_batch_id": st.last_batch_id,
                          "events_processed": st.events, "open_windows": len(st.windows)})
        print(f"[stage2] restored state from snapshot: batch {st.last_batch_id}, {st.events} events", flush=True)
    else:
        st = State(cfg)

    iv = {"t": time.time(), "n": 0, "lat": [], "pts": [], "s1": []}      # per report-interval accumulators
    ctl = {"last_data": time.time(), "flushed_after_data": False, "got_data": False}

    # ------------------------------------------------------------------ reports
    def window_report(win):
        n_routes = len(win.routes)
        est = win.hll.estimate()
        exact_bytes = sys.getsizeof(win.routes) + n_routes * 28
        hll = {"exact_routes": n_routes, "estimate": round(est, 1),
               "error_pct": round(abs(est - n_routes) / n_routes * 100, 3) if n_routes else None,
               "precision_p": win.hll.p, "registers_m": win.hll.m,
               "expected_rel_std_err_pct": win.hll.params()["expected_rel_std_err_pct"],
               "exact_set_bytes": exact_bytes, "sketch_bytes": win.hll.memory_bytes(),
               "window_events": win.n}
        ex_f, ex_z, ex_d = diverse_from_zone_sets(list(win.zone_dests.values()), div_thr)
        ev_sets = {}
        for z, d in win.ev_sample:
            ev_sets.setdefault(z, set()).add(d)
        ev_f, ev_z, ev_d = diverse_from_zone_sets(list(ev_sets.values()), div_thr)
        en_f, en_z, en_d = diverse_from_zone_sets([e[1] for e in win.entity.zones.values()], div_thr)

        def err(est_):
            return None if (est_ is None or ex_f is None) else round(abs(est_ - ex_f) * 100, 2)  # percentage points
        diverse = {"threshold_distinct_dropoffs": div_thr, "budget_events": win.budget,
                   "exact": {"fraction": None if ex_f is None else round(ex_f, 4), "active_zones": ex_z,
                             "diverse_zones": ex_d},
                   "event_sampling": {"fraction": None if ev_f is None else round(ev_f, 4), "zones_seen": ev_z,
                                      "diverse_zones": ev_d, "events_stored": len(win.ev_sample),
                                      "abs_error_pp": err(ev_f)},
                   "entity_sampling": {"fraction": None if en_f is None else round(en_f, 4), "zones_kept": en_z,
                                       "diverse_zones": en_d, "events_stored": win.entity.stored,
                                       "abs_error_pp": err(en_f)}}
        return hll, diverse

    def common_fields(kind, win, batch_id, extra_closed_by=None, reset=True):
        now = time.time()
        st.report_seq += 1
        lat = np.concatenate(iv["lat"]) if iv["lat"] else np.array([])
        elapsed = max(1e-6, now - iv["t"])
        pts = np.concatenate(iv["pts"]) if iv["pts"] else np.array([])
        s1 = np.concatenate(iv["s1"]) if iv["s1"] else np.array([])
        prod_eps = len(pts) / ((pts.max() - pts.min()) / 1000) if len(pts) > 1 and pts.max() > pts.min() else None
        s1_eps = len(s1) / ((s1.max() - s1.min()) / 1000 + float(cfg['trigger_seconds'])) if len(s1) > 1 else None
        lag_total, lag_per = lag_probe.lag(st.consumed_next)
        n_f = max(1, st.tn + st.fp)
        n_t = max(1, st.tp + st.fn)
        sampling_main = st.res[int(cfg["primary_reservoir_k"])].report() or {}
        by_k = {str(k): r.report() for k, r in st.res.items() if r.n}
        sampling = {"k": sampling_main.get("k"), "exact_mean_fare": sampling_main.get("exact_mean_fare"),
                    "sample_mean_fare": sampling_main.get("sample_mean_fare"),
                    "error_pct": sampling_main.get("error_pct"), "by_k": by_k}
        dg_k = int(cfg["dgim_primary_k"])
        dgim_all = {}
        for k in cfg["dgim_queries"]:
            ex, es = st.dgim.exact(int(k)), st.dgim.estimate(int(k))
            dgim_all[str(k)] = {"exact_ones": ex, "estimate": round(es, 1), "abs_error": round(abs(es - ex), 1),
                                "error_pct": round(abs(es - ex) / ex * 100, 3) if ex else None}
        p = dgim_all.get(str(dg_k)) or {}
        dgim = {"k": dg_k, "exact_ones": p.get("exact_ones"), "estimate": p.get("estimate"),
                "error_pct": p.get("error_pct"), "buckets": st.dgim.n_buckets(), "r": st.dgim.r,
                "window_N": st.dgim.N, "all_k": dgim_all}
        bloom = {"fp_rate": round(st.fp / n_f, 5), "fn_rate": round(st.fn / n_t, 5), "inserted_ids": st.tn + st.fp,
                 "bit_array_size": bm, "num_hashes": bk, "true_positives": st.tp, "false_positives": st.fp,
                 "false_negatives": st.fn, "true_negatives": st.tn, "fp_examples": st.fp_examples[:3]}
        obj = {"run_id": run_id, "kind": kind, "report_id": f"{run_id}:{kind}:{win.start if win else 'x'}:{batch_id}:{st.report_seq}",
               "report_ts_ms": int(now * 1000), "batch_id": batch_id,
               "window_start": iso(win.start) if win else None, "window_end": iso(win.start + W) if win else None,
               "events_processed": st.events,
               "producer_eps": None if prod_eps is None else round(prod_eps, 1),
               "stage1_eps": None if s1_eps is None else round(s1_eps, 1),
               "stage2_eps": round(iv["n"] / elapsed, 1), "consumer_lag": lag_total,
               "lag_per_partition": {str(k): v for k, v in lag_per.items()},
               "latency_p50_ms": int(np.percentile(lat, 50)) if len(lat) else None,
               "latency_p95_ms": int(np.percentile(lat, 95)) if len(lat) else None,
               "bloom": bloom, "sampling": sampling, "dgim": dgim,
               "event_time": {"watermark": iso(st.max_epoch - lateness) if st.max_epoch else None,
                              "allowed_lateness_min": int(cfg["allowed_lateness_minutes"]),
                              "out_of_order_included": st.ooo_included, "out_of_order_gt_5min_included": st.behind_gt_5min, "late_dropped": st.late_dropped,
                              "out_of_order_example": st.ooo_example, "dropped_example": st.drop_example},
               "clean_partition_counts": {str(k): v for k, v in sorted(st.part_counts.items())}}
        if extra_closed_by:
            obj["closed_by"] = extra_closed_by
        if reset:                                   # only periodic reports start a new measurement interval
            iv.update({"t": now, "n": 0, "lat": [], "pts": [], "s1": []})
        return obj

    def emit(obj):
        producer.produce(out_topic, json.dumps(obj))
        producer.flush()

    def finalize_window(win, batch_id, reason):
        obj = common_fields("window_final", win, batch_id, reason, reset=False)
        obj["hll"], obj["diverse"] = window_report(win)
        emit(obj)
        st.closed.add(win.start)
        del st.windows[win.start]

    def snapshot():
        tmp = snap_path + ".tmp"
        with open(tmp, "wb") as f:
            pickle.dump(st, f, protocol=pickle.HIGHEST_PROTOCOL)
        os.replace(tmp, snap_path)

    # ------------------------------------------------------------------ micro-batch
    def process(batch_df, batch_id):
        t_start = time.time()
        pdf = (batch_df.select("partition", "offset", "timestamp", F.col("value").cast("string").alias("v"))
               .select("partition", "offset", "timestamp", F.from_json("v", clean_schema).alias("e"))
               .select("partition", "offset", "timestamp", "e.*")).toPandas()
        if len(pdf) == 0:
            return
        pdf = pdf.sort_values(["timestamp", "partition", "offset"], kind="stable")
        with lock:
            ctl["got_data"] = True
            ctl["last_data"] = time.time()
            if batch_id <= st.last_batch_id:
                events_log.write({"ts": time.time(), "event": "replayed_batch_skipped", "batch_id": batch_id,
                                  "rows": len(pdf), "snapshot_batch_id": st.last_batch_id})
                print(f"[stage2] batch {batch_id} already in the restored state -> skipped (idempotent replay)", flush=True)
                return
            n = len(pdf)
            ctl["last_data"] = time.time()
            ctl["flushed_after_data"] = False
            ep = pdf["event_epoch_s"].to_numpy(dtype=np.int64)
            zp = pdf["pickup_zone"].to_numpy(dtype=np.int64)
            zd = pdf["dropoff_zone"].to_numpy(dtype=np.int64)
            fare = pdf["fare_amount"].to_numpy(dtype=np.float64)
            dist = pdf["trip_distance"].to_numpy(dtype=np.float64)
            slow = pdf["slow_trip_bit"].to_numpy(dtype=np.int64)
            bl = pdf["bloom_seen_before"].to_numpy(dtype=np.int8)
            ex = pdf["exact_seen_before"].to_numpy(dtype=np.int8)
            pts = pdf["producer_ts_ms"].to_numpy(dtype=np.int64)
            s1ts = pdf["stage1_ts_ms"].to_numpy(dtype=np.int64)

            # ---- Bloom evaluation against Stage 1's ground truth
            st.tp += int(((bl == 1) & (ex == 1)).sum()); st.fp += int(((bl == 1) & (ex == 0)).sum())
            st.fn += int(((bl == 0) & (ex == 1)).sum()); st.tn += int(((bl == 0) & (ex == 0)).sum())
            if len(st.fp_examples) < 5:
                for eid in pdf["event_id"].to_numpy()[(bl == 1) & (ex == 0)][: 5 - len(st.fp_examples)]:
                    st.fp_examples.append(str(eid))

            # ---- event time: out-of-order / late detection with a running maximum (arrival order)
            start_max = st.max_epoch if st.max_epoch is not None else ep[0]
            prev_max = np.maximum.accumulate(np.concatenate([[start_max], ep]))[:-1]
            wstart = (ep // W) * W
            too_late = (wstart + W) <= (prev_max - lateness)          # window already closed by the watermark
            ooo = (ep < prev_max) & ~too_late
            st.ooo_included += int(ooo.sum())
            st.late_dropped += int(too_late.sum())
            if ooo.any():                                       # keep the MOST delayed event that was still accepted
                behind = np.where(ooo, prev_max - ep, 0)
                i = int(np.argmax(behind))
                if st.ooo_example is None or behind[i] / 60 > st.ooo_example["behind_by_min"]:
                    st.ooo_example = {"event_id": pdf["event_id"].iloc[i], "event_time": iso(int(ep[i])),
                                      "max_event_time_seen": iso(int(prev_max[i])),
                                      "behind_by_min": round(float(behind[i]) / 60, 1),
                                      "window_start": iso(int(wstart[i])), "outcome": "included in its (still open) window"}
            st.behind_gt_5min += int((ooo & ((prev_max - ep) > 300)).sum())
            if too_late.any() and st.drop_example is None:
                i = int(np.argmax(too_late))
                st.drop_example = {"event_id": pdf["event_id"].iloc[i], "event_time": iso(int(ep[i])),
                                   "window_start": iso(int(wstart[i])),
                                   "watermark": iso(int(prev_max[i] - lateness)),
                                   "outcome": "discarded: its window was already closed by the watermark"}
            keep = ~too_late
            # ---- the accepted events feed every sketch (in arrival order)
            fare_k, dist_k, slow_k = fare[keep], dist[keep], slow[keep]
            for r in st.res.values():
                r.add_many(fare_k, dist_k)
            st.dgim.add_bits(slow_k.tolist())
            st.events += int(keep.sum())

            # ---- per-window structures
            ws_k, zp_k, zd_k = wstart[keep], zp[keep], zd[keep]
            for w in np.unique(ws_k):
                w = int(w)
                win = st.windows.get(w)
                if win is None:
                    win = st.windows[w] = WindowState(w, cfg)
                m = ws_k == w
                z, d = zp_k[m], zd_k[m]
                routes = z * 1000 + d
                win.n += int(m.sum())
                win.routes.update(routes.tolist())
                win.hll.add_many(routes)
                for pair in np.unique(routes).tolist():
                    win.zone_dests.setdefault(pair // 1000, set()).add(pair % 1000)
                B = win.budget
                rng = win.ev_rng.random
                sample = win.ev_sample
                seen_before = win.n - len(z)
                ent_add = win.entity.add
                for j, (zz, dd) in enumerate(zip(z.tolist(), d.tolist())):
                    cnt = seen_before + j + 1
                    if cnt <= B:
                        sample.append((zz, dd))
                    else:
                        r_ = int(rng() * cnt)
                        if r_ < B:
                            sample[r_] = (zz, dd)
                    ent_add(zz, dd)

            st.max_epoch = int(max(start_max, ep.max()))
            for p_, c_ in pdf.groupby("partition").size().items():
                st.part_counts[int(p_)] = st.part_counts.get(int(p_), 0) + int(c_)
            for p_, o_ in pdf.groupby("partition")["offset"].max().items():
                st.consumed_next[int(p_)] = max(st.consumed_next.get(int(p_), 0), int(o_) + 1)

            now_ms = int(time.time() * 1000)
            lat = (now_ms - pts).astype(np.float64)
            lat_file.write(lat.astype(np.float32).tobytes()); lat_file.flush()
            iv["n"] += n; iv["lat"].append(lat); iv["pts"].append(pts); iv["s1"].append(s1ts)

            # ---- windows closed by the watermark, then the periodic report
            wm = st.max_epoch - lateness
            for w in sorted(w for w in list(st.windows) if w + W <= wm):
                finalize_window(st.windows[w], batch_id, "watermark")
            if time.time() - iv["t"] >= float(cfg["report_interval_sec"]) and st.windows:
                cur = st.windows[max(st.windows)]
                obj = common_fields("report", cur, batch_id)
                obj["hll"], obj["diverse"] = window_report(cur)
                emit(obj)
            st.last_batch_id = batch_id
            snapshot()
            t_end = time.time()
            lag_total, lag_per = lag_probe.lag(st.consumed_next)
            batch_log.write({"batch_id": batch_id, "ts_ms": int(t_end * 1000), "start_ms": int(t_start * 1000),
                             "rows": n, "accepted": int(keep.sum()), "proc_ms": int((t_end - t_start) * 1000),
                             "lag_clean": lag_total, "lag_per_partition": {str(k): v for k, v in lag_per.items()},
                             "events_total": st.events, "p50_ms": float(np.percentile(lat, 50)),
                             "p95_ms": float(np.percentile(lat, 95)), "open_windows": len(st.windows)})

    def flush_all(reason):
        with lock:
            if not st.windows:
                return
            for w in sorted(st.windows):
                finalize_window(st.windows[w], st.last_batch_id, reason)
            snapshot()
            events_log.write({"ts": time.time(), "event": "flush_all", "reason": reason, "events": st.events})
            print(f"[stage2] flushed all open windows ({reason}); events={st.events}", flush=True)

    stream = read_kafka(spark, cfg, cfg["topics"]["clean"], f"stage2-{run_id}")
    q = (stream.writeStream.foreachBatch(process)
         .option("checkpointLocation", os.path.join(run_dir, "ckpt_stage2"))
         .trigger(processingTime=f"{int(cfg['trigger_seconds'])} seconds").start())
    mark(run_dir, "stage2.ready")
    print(f"[stage2] started: local[{cfg['consumers']}], window={cfg['window_minutes']}min, lateness={cfg['allowed_lateness_minutes']}min", flush=True)
    idle = float(cfg["idle_flush_sec"])
    try:
        while q.isActive:
            time.sleep(1)
            if (ctl["got_data"] and not ctl["flushed_after_data"] and time.time() - ctl["last_data"] > idle and st.events > 0):
                flush_all("idle_flush")
                ctl["flushed_after_data"] = True
                mark(run_dir, "stage2.flushed")
    except KeyboardInterrupt:
        pass
    finally:
        q.stop()


if __name__ == "__main__":
    main()
