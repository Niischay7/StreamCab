"""Build results/experiment_summary.csv from runs/<run_id>/ logs.   usage: summarize.py [run_id ...]"""
import csv
import glob
import json
import os
import sys

import numpy as np

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)


def jl(path):
    if not os.path.exists(path):
        return []
    out = []
    with open(path) as f:
        for line in f:
            line = line.strip()
            if line:
                try:
                    out.append(json.loads(line))
                except json.JSONDecodeError:
                    pass
    return out


def stage_throughput(batches, rows_key):
    """(avg eps until 95% of the events are processed, capacity eps = median rows/proc_time of busy batches)"""
    busy = [b for b in batches if b[rows_key] > 0]
    if not busy:
        return None, None
    busy = sorted(busy, key=lambda b: b["ts_ms"])
    total = sum(b[rows_key] for b in busy)
    cum, cut = 0, busy[-1]
    for b in busy:                                   # stop at 95% of the events: the last 5% are the delayed/duplicate tail
        cum += b[rows_key]
        if cum >= 0.95 * total:
            cut = b
            break
    t0 = busy[0]["start_ms"]
    avg = cum / max(1e-6, (cut["ts_ms"] - t0) / 1000)
    big = [b[rows_key] / (b["proc_ms"] / 1000) for b in busy if b[rows_key] >= 1500 and b["proc_ms"] > 0]
    cap = float(np.median(big)) if big else None
    return avg, cap


def mean(xs):
    xs = [x for x in xs if x is not None]
    return float(np.mean(xs)) if xs else None


def r(x, n=3):
    return None if x is None else round(float(x), n)


def summarize_run(run_dir):
    run_id = os.path.basename(run_dir.rstrip("/"))
    cfgp = os.path.join(run_dir, "config.yaml")
    import yaml
    cfg = yaml.safe_load(open(cfgp)) if os.path.exists(cfgp) else {}
    prod = json.load(open(os.path.join(run_dir, "producer_stats.json"))) if os.path.exists(os.path.join(run_dir, "producer_stats.json")) else {}
    s1 = jl(os.path.join(run_dir, "stage1_batches.jsonl"))
    s2 = jl(os.path.join(run_dir, "stage2_batches.jsonl"))
    res = jl(os.path.join(run_dir, "results.jsonl"))
    topo = json.load(open(os.path.join(run_dir, "topic_offsets.json"))) if os.path.exists(os.path.join(run_dir, "topic_offsets.json")) else {}
    fcs = json.load(open(os.path.join(run_dir, "final_consumer_stats.json"))) if os.path.exists(os.path.join(run_dir, "final_consumer_stats.json")) else {}

    row = {"run_id": run_id, "partitions": cfg.get("partitions"), "consumers": cfg.get("consumers"),
           "key_mode": cfg.get("key_mode"), "target_rate": cfg.get("producer_rate")}
    row["produced_eps_actual"] = prod.get("actual_eps")
    row["messages_sent"] = prod.get("messages_sent")
    a1, c1 = stage_throughput(s1, "rows_in")
    a2, c2 = stage_throughput(s2, "rows")
    row.update({"stage1_eps_avg": r(a1, 1), "stage1_capacity_eps": r(c1, 1), "stage2_eps_avg": r(a2, 1),
                "stage2_capacity_eps": r(c2, 1)})
    # latency: raw per-event values written by Stage 2 (survive a restart because the file is append-only)
    latp = os.path.join(run_dir, "latencies.f32")
    if os.path.exists(latp) and os.path.getsize(latp) > 0:
        lat = np.fromfile(latp, dtype=np.float32)
        row["latency_p50_ms"], row["latency_p95_ms"] = r(np.percentile(lat, 50), 0), r(np.percentile(lat, 95), 0)
    row["max_lag_raw"] = max([b.get("lag_raw", 0) for b in s1] or [0])
    row["max_lag_clean"] = max([b.get("lag_clean", 0) for b in s2] or [0])
    for name in ("raw", "clean"):
        pc = topo.get(name)
        if pc:
            tot = sum(pc.values())
            row[f"skew_{name}_busiest_frac"] = r(max(pc.values()) / tot, 4) if tot else None
            row[f"{name}_partition_counts"] = "/".join(str(pc[k]) for k in sorted(pc, key=int))
    row["stage1_rejected"] = s1[-1]["totals"]["rejected"] if s1 else None
    row["events_processed_stage2"] = s2[-1]["events_total"] if s2 else None

    reports = [x for x in res if x.get("kind") == "report"]
    finals = [x for x in res if x.get("kind") == "window_final"]
    last = (reports or finals or [None])[-1] if (reports or finals) else None
    allm = sorted(reports + finals, key=lambda x: x["report_ts_ms"])
    if allm:
        last = allm[-1]
        b = last["bloom"]
        row.update({"bloom_fp_rate": b["fp_rate"], "bloom_fn_rate": b["fn_rate"], "bloom_false_positives": b["false_positives"],
                    "bloom_inserted": b["inserted_ids"]})
        for k, v in last["sampling"]["by_k"].items():
            row[f"fare_err_pct_k{k}"] = v["error_pct"]
            row[f"dist_err_pct_k{k}"] = v["distance_error_pct"]
        et = last["event_time"]
        row.update({"late_dropped": et["late_dropped"], "out_of_order_included": et["out_of_order_included"]})
    full = [x for x in finals if x["hll"]["window_events"] >= 1000]
    row["hll_err_pct_mean"] = r(mean([x["hll"]["error_pct"] for x in full]), 3)
    row["hll_err_pct_max"] = r(max([x["hll"]["error_pct"] for x in full] or [0]), 3)
    for k in ("1000", "5000", "10000"):
        e = [x["dgim"]["all_k"][k]["error_pct"] for x in reports if x["events_processed"] >= 10000 and k in x["dgim"]["all_k"]]
        row[f"dgim_err_pct_mean_k{k}"] = r(mean(e), 3)
    row["dgim_buckets"] = allm[-1]["dgim"]["buckets"] if allm else None
    big = [x for x in finals if x["diverse"]["exact"]["active_zones"] and x["hll"]["window_events"] > x["diverse"]["budget_events"] * 2]
    row["diverse_event_err_pp_mean"] = r(mean([x["diverse"]["event_sampling"]["abs_error_pp"] for x in big]), 2)
    row["diverse_entity_err_pp_mean"] = r(mean([x["diverse"]["entity_sampling"]["abs_error_pp"] for x in big]), 2)
    row["diverse_windows_evaluated"] = len(big)
    lw = [x for x in finals if x.get("lsh")]
    withp = [x for x in lw if x["lsh"]["true_pairs"]]
    row["lsh_windows"] = len(lw)
    row["lsh_recall_mean_20x5"] = r(mean([x["lsh"]["recall"] for x in withp]), 4)
    row["lsh_cand_reduction_mean_20x5"] = r(mean([x["lsh"]["candidate_reduction"] for x in lw if x["lsh"]["candidate_reduction"] is not None]), 4)
    row["lsh_ms_mean_20x5"] = r(mean([x["lsh"]["lsh_latency_ms"] for x in withp]), 3)
    row["exact_ms_mean"] = r(mean([x["lsh"]["exact_latency_ms"] for x in withp]), 3)
    for (b_, r_) in [(50, 2), (10, 10)]:
        sel = [[s for s in x["lsh_settings"] if s["bands"] == b_ and s["rows"] == r_] for x in withp]
        sel = [s[0] for s in sel if s]
        row[f"lsh_recall_mean_{b_}x{r_}"] = r(mean([s["recall"] for s in sel]), 4)
        row[f"lsh_cand_reduction_mean_{b_}x{r_}"] = r(mean([s["candidate_reduction"] for s in sel]), 4)
        row[f"lsh_ms_mean_{b_}x{r_}"] = r(mean([s["lsh_latency_ms"] for s in sel]), 3)
    row["duplicate_reports_seen"] = fcs.get("duplicates")
    return row


def main():
    ids = sys.argv[1:]
    dirs = [os.path.join(ROOT, "runs", i) for i in ids] if ids else sorted(d for d in glob.glob(os.path.join(ROOT, "runs", "*")) if os.path.isdir(d) and os.path.exists(os.path.join(d, "config.yaml")))
    rows = [summarize_run(d) for d in dirs]
    out = os.path.join(ROOT, "results", "experiment_summary.csv")
    existing = []
    if ids and os.path.exists(out):                               # update only the given runs, keep the rest
        with open(out) as f:
            existing = [x for x in csv.DictReader(f) if x["run_id"] not in ids]
    keys = []
    for x in existing + rows:
        for k in x:
            if k not in keys:
                keys.append(k)
    os.makedirs(os.path.dirname(out), exist_ok=True)
    with open(out, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        for x in existing + rows:
            w.writerow(x)
    print(f"wrote {out} ({len(existing)+len(rows)} runs)")


if __name__ == "__main__":
    main()
