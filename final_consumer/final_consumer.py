"""Final consumer: taxi.metrics + taxi.lsh  ->  console + results.jsonl (+ per-run results.jsonl)

* periodic Stage-2 reports are written as they arrive (lsh = null)
* when a window is closed, the Stage-2 'window_final' message is merged with the Stage-3 'lsh_window' message of the
  same window so that one JSON object contains bloom / sampling / hll / dgim / lsh as required by the assignment
* report_ids are de-duplicated: after a Stage-2 restart (at-least-once output) the same report can arrive twice;
  the number of duplicates seen is stored in final_consumer_stats.json
"""
import json
import os
import signal
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from confluent_kafka import Consumer

from common.config import stage_args, ROOT

MERGE_TIMEOUT = 40.0


def short(o):
    s = f"[{o['run_id']}] {o['kind'][:6]:6s} win={str(o.get('window_start'))[5:13]} ev={o.get('events_processed')}"
    s += f" prod={o.get('producer_eps')}/s s2={o.get('stage2_eps')}/s lag={o.get('consumer_lag')}"
    s += f" p50={o.get('latency_p50_ms')}ms p95={o.get('latency_p95_ms')}ms"
    b, h, d, sm = o.get("bloom") or {}, o.get("hll") or {}, o.get("dgim") or {}, o.get("sampling") or {}
    s += f" | bloom fp={b.get('fp_rate')} fn={b.get('fn_rate')} | fare err={sm.get('error_pct')}%"
    s += f" | hll {h.get('exact_routes')}->{h.get('estimate')} ({h.get('error_pct')}%)"
    s += f" | dgim k={d.get('k')} {d.get('exact_ones')}->{d.get('estimate')} ({d.get('error_pct')}%)"
    l = o.get("lsh")
    if l:
        s += f" | lsh cand={l.get('candidates')} true={l.get('true_pairs')} recall={l.get('recall')} red={l.get('candidate_reduction')}"
    return s


def main():
    args, cfg, run_dir = stage_args("final consumer")
    run_id = args.run_id
    os.makedirs(os.path.join(ROOT, "results"), exist_ok=True)
    f_global = open(os.path.join(ROOT, "results", "results.jsonl"), "a", buffering=1)
    f_run = open(os.path.join(run_dir, "results.jsonl"), "a", buffering=1)
    c = Consumer({"bootstrap.servers": cfg["kafka_bootstrap"], "group.id": f"final-consumer-{run_id}",
                  "auto.offset.reset": "earliest", "enable.auto.commit": True})
    c.subscribe([cfg["topics"]["metrics"], cfg["topics"]["lsh"]])
    seen, dup = set(), 0
    pend_m, pend_l = {}, {}        # window_start -> (message, arrival time)
    counts = {"report": 0, "window_final": 0, "lsh_window": 0, "merged": 0, "unmerged": 0, "duplicates": 0}
    stop = {"flag": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))
    signal.signal(signal.SIGINT, lambda *_: stop.update(flag=True))

    def write(o):
        line = json.dumps(o)
        f_global.write(line + "\n")
        f_run.write(line + "\n")
        print(short(o), flush=True)

    def merge(ws, force=False):
        m, l = pend_m.get(ws), pend_l.get(ws)
        if m and l:
            o = dict(m[0])
            lsh = dict(l[0])
            o["lsh"] = lsh["lsh"]
            o["lsh_settings"] = lsh["settings"]
            o["lsh_window"] = {k: lsh[k] for k in ("active_zones", "all_pairs", "pickup_zones_seen", "exact_all_pairs_ms",
                                                   "candidate_pairs_total", "jaccard_threshold", "min_trips")}
            o["lsh_candidate_pairs_sample"] = lsh["candidate_pairs"][:25]
            o["lsh_example_true_pairs"] = lsh["example_true_pairs"]
            write(o)
            counts["merged"] += 1
            del pend_m[ws], pend_l[ws]
        elif force and m:
            o = dict(m[0]); o["lsh"] = None
            write(o)
            counts["unmerged"] += 1
            del pend_m[ws]
        elif force and l:
            del pend_l[ws]

    last_check = time.time()
    while not stop["flag"]:
        msg = c.poll(0.5)
        if msg is not None and not msg.error():
            o = json.loads(msg.value())
            if o["report_id"] in seen:
                counts["duplicates"] += 1
                continue
            seen.add(o["report_id"])
            counts[o["kind"]] = counts.get(o["kind"], 0) + 1
            if o["kind"] == "report":
                o = dict(o); o["lsh"] = None
                write(o)
            elif o["kind"] == "window_final":
                pend_m[o["window_start"]] = (o, time.time())
                merge(o["window_start"])
            elif o["kind"] == "lsh_window":
                pend_l[o["window_start"]] = (o, time.time())
                merge(o["window_start"])
        if time.time() - last_check > 2:
            last_check = time.time()
            for ws in list(pend_m):
                if time.time() - pend_m[ws][1] > MERGE_TIMEOUT:
                    merge(ws, force=True)
    # drain what is still pending, then stop
    for _ in range(10):
        msg = c.poll(0.2)
        if msg is None or msg.error():
            break
    for ws in list(pend_m):
        merge(ws, force=True)
    with open(os.path.join(run_dir, "final_consumer_stats.json"), "w") as f:
        json.dump(counts, f, indent=2)
    c.close()
    print("[final_consumer] stopped", counts, flush=True)


if __name__ == "__main__":
    main()
