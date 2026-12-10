"""Stage 3 - taxi.clean -> taxi.lsh   (Spark Structured Streaming + driver-side LSH)

For every 60-minute event-time window, build S(P) = set of drop-off zones for each pickup zone P with >= 20 trips,
then
  1. MinHash signature (100 hashes) for each S(P)
  2. banding (default 20 bands x 5 rows, plus the extra settings of config.yaml, all with 100 hashes)
  3. candidate pairs = pairs sharing a bucket in at least one band
  4. exact Jaccard for the candidates only; keep pairs >= 0.50
  5. evaluation only: exact Jaccard for ALL pairs of active zones = ground truth
and publish recall / candidate precision / candidate reduction / latencies to taxi.lsh.
Windows are closed by the same event-time watermark policy as in Stage 2.
"""
import json
import os
import sys
import threading
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import numpy as np
from confluent_kafka import Producer

from common.config import stage_args
from common.sketches import MinHasher, jaccard, lsh_candidates
from common.spark_utils import build_spark, read_kafka, JsonlLog, mark


def iso(epoch_s):
    return datetime.fromtimestamp(epoch_s, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def main():
    args, cfg, run_dir = stage_args("stage 3: minhash lsh")
    run_id = args.run_id
    spark = build_spark("stage3-lsh", int(cfg["stage3_slots"]), driver_mem="1g")
    from pyspark.sql import functions as F, types as T

    schema = T.StructType([
        T.StructField("event_id", T.StringType()), T.StructField("pickup_zone", T.IntegerType()),
        T.StructField("dropoff_zone", T.IntegerType()), T.StructField("event_epoch_s", T.LongType())])
    W = int(cfg["window_minutes"]) * 60
    lateness = int(cfg["allowed_lateness_minutes"]) * 60
    thr = float(cfg["jaccard_threshold"])
    min_trips = int(cfg["lsh_min_trips"])
    H = int(cfg["lsh_num_hashes"])
    settings = [(int(cfg["lsh_bands"]), int(cfg["lsh_rows_per_band"]))] + \
               [(int(b), int(r)) for b, r in cfg.get("lsh_extra_settings", [])]
    for b, r in settings:
        assert b * r == H, f"bands*rows must equal {H} hash values (got {b}x{r})"
    mh = MinHasher(H)
    producer = Producer({"bootstrap.servers": cfg["kafka_bootstrap"], "linger.ms": 5, "acks": 1})
    out_topic = cfg["topics"]["lsh"]
    log = JsonlLog(os.path.join(run_dir, "stage3_batches.jsonl"))
    lock = threading.Lock()
    S = {"windows": {}, "closed": set(), "max_epoch": None, "events": 0, "late_dropped": 0, "seq": 0}
    ctl = {"last_data": time.time(), "flushed": False, "got_data": False}

    def close_window(ws, zones, reason):
        """zones: pickup zone -> [n_trips, set(dropoffs)]"""
        active = {z: v[1] for z, v in zones.items() if v[0] >= min_trips}
        A = len(active)
        n_pairs = A * (A - 1) // 2
        # ---- ground truth (evaluation only): exact Jaccard over all pairs of active zones
        t0 = time.perf_counter()
        zl = sorted(active)
        true_pairs = {}
        for i in range(A):
            si = active[zl[i]]
            for j in range(i + 1, A):
                jv = jaccard(si, active[zl[j]])
                if jv >= thr:
                    true_pairs[(zl[i], zl[j])] = jv
        exact_ms = (time.perf_counter() - t0) * 1000
        # ---- MinHash signatures (shared by all banding settings)
        t0 = time.perf_counter()
        sigs = {z: mh.signature(s) for z, s in active.items()}
        sig_ms = (time.perf_counter() - t0) * 1000
        res, default_pairs = [], []
        for si_, (b, r) in enumerate(settings):
            t0 = time.perf_counter()
            cands = lsh_candidates(sigs, b, r)
            found = {}
            for (a, c) in cands:                             # exact Jaccard only for candidates
                jv = jaccard(active[a], active[c])
                if jv >= thr:
                    found[(a, c)] = jv
            band_ms = (time.perf_counter() - t0) * 1000
            tp_c = sum(1 for p in cands if p in true_pairs)
            rec = (len(set(found) & set(true_pairs)) / len(true_pairs)) if true_pairs else None
            res.append({"bands": b, "rows": r, "candidates": len(cands), "candidates_true_similar": tp_c,
                        "pairs_returned": len(found), "true_pairs": len(true_pairs), "recall": None if rec is None else round(rec, 4),
                        "candidate_precision": round(tp_c / len(cands), 4) if cands else None,
                        "candidate_reduction": round(1 - len(cands) / n_pairs, 4) if n_pairs else None,
                        "lsh_latency_ms": round(sig_ms + band_ms, 3), "signature_ms": round(sig_ms, 3),
                        "band_and_verify_ms": round(band_ms, 3),
                        "s_curve_threshold": round((1 / b) ** (1 / r), 3)})
            if si_ == 0:
                default_pairs = [{"zone_a": a, "zone_b": c, "exact_jaccard": round(jaccard(active[a], active[c]), 4),
                                  "truly_similar": (a, c) in true_pairs} for (a, c) in sorted(cands)]
        S["seq"] += 1
        d = res[0]
        obj = {"run_id": run_id, "kind": "lsh_window", "report_id": f"{run_id}:lsh:{ws}",
               "report_ts_ms": int(time.time() * 1000), "window_start": iso(ws), "window_end": iso(ws + W),
               "closed_by": reason, "pickup_zones_seen": len(zones), "active_zones": A, "all_pairs": n_pairs,
               "jaccard_threshold": thr, "min_trips": min_trips, "exact_all_pairs_ms": round(exact_ms, 3),
               "lsh": {"candidates": d["candidates"], "true_pairs": d["true_pairs"], "recall": d["recall"],
                       "candidate_reduction": d["candidate_reduction"], "candidate_precision": d["candidate_precision"],
                       "bands": d["bands"], "rows": d["rows"], "lsh_latency_ms": d["lsh_latency_ms"],
                       "exact_latency_ms": round(exact_ms, 3)},
               "settings": res,
               "candidate_pairs": default_pairs[: int(cfg["lsh_max_candidate_pairs_logged"])],
               "candidate_pairs_total": len(default_pairs),
               "example_true_pairs": [{"zone_a": a, "zone_b": c, "exact_jaccard": round(v, 4)}
                                      for (a, c), v in sorted(true_pairs.items(), key=lambda kv: -kv[1])[:5]]}
        producer.produce(out_topic, json.dumps(obj))
        producer.flush()

    def process(batch_df, batch_id):
        t_start = time.time()
        pdf = (batch_df.select("partition", "offset", "timestamp", F.col("value").cast("string").alias("v"))
               .select("partition", "offset", "timestamp", F.from_json("v", schema).alias("e"))
               .select("partition", "offset", "timestamp", "e.*")).toPandas()
        if len(pdf) == 0:
            return
        pdf = pdf.sort_values(["timestamp", "partition", "offset"], kind="stable")
        with lock:
            ctl["last_data"] = time.time()
            ctl["flushed"] = False
            ctl["got_data"] = True
            ep = pdf["event_epoch_s"].to_numpy(dtype=np.int64)
            zp = pdf["pickup_zone"].to_numpy(dtype=np.int64)
            zd = pdf["dropoff_zone"].to_numpy(dtype=np.int64)
            start_max = S["max_epoch"] if S["max_epoch"] is not None else ep[0]
            prev_max = np.maximum.accumulate(np.concatenate([[start_max], ep]))[:-1]
            ws = (ep // W) * W
            late = (ws + W) <= (prev_max - lateness)
            S["late_dropped"] += int(late.sum())
            keep = ~late
            ws, zp, zd = ws[keep], zp[keep], zd[keep]
            for w in np.unique(ws):
                m = ws == w
                zones = S["windows"].setdefault(int(w), {})
                zz, dd = zp[m], zd[m]
                for z in np.unique(zz).tolist():
                    e = zones.setdefault(z, [0, set()])
                    sel = zz == z
                    e[0] += int(sel.sum())
                    e[1].update(dd[sel].tolist())
            S["events"] += int(keep.sum())
            S["max_epoch"] = int(max(start_max, ep.max()))
            wm = S["max_epoch"] - lateness
            closed_now = 0
            for w in sorted(w for w in list(S["windows"]) if w + W <= wm):
                close_window(w, S["windows"].pop(w), "watermark")
                S["closed"].add(w)
                closed_now += 1
            log.write({"batch_id": batch_id, "ts_ms": int(time.time() * 1000), "rows": len(pdf),
                       "proc_ms": int((time.time() - t_start) * 1000), "events_total": S["events"],
                       "windows_closed": closed_now, "late_dropped": S["late_dropped"]})

    def flush_all(reason):
        with lock:
            for w in sorted(S["windows"]):
                close_window(w, S["windows"][w], reason)
                S["closed"].add(w)
            S["windows"].clear()
            print(f"[stage3] flushed all open windows ({reason})", flush=True)

    stream = read_kafka(spark, cfg, cfg["topics"]["clean"], f"stage3-{run_id}")
    q = (stream.writeStream.foreachBatch(process)
         .option("checkpointLocation", os.path.join(run_dir, "ckpt_stage3"))
         .trigger(processingTime=f"{int(cfg['trigger_seconds'])} seconds").start())
    mark(run_dir, "stage3.ready")
    print(f"[stage3] started: local[{cfg['stage3_slots']}], LSH settings (bands x rows) = {settings}", flush=True)
    idle = float(cfg["idle_flush_sec"])
    try:
        while q.isActive:
            time.sleep(1)
            if ctl["got_data"] and not ctl["flushed"] and time.time() - ctl["last_data"] > idle and S["events"] > 0:
                flush_all("idle_flush")
                ctl["flushed"] = True
                mark(run_dir, "stage3.flushed")
    except KeyboardInterrupt:
        pass
    finally:
        q.stop()


if __name__ == "__main__":
    main()
