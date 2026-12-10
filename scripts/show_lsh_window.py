"""Show the LSH candidate pairs with exact Jaccard for one window.   usage: show_lsh_window.py [run_id] [window_index]"""
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
run = sys.argv[1] if len(sys.argv) > 1 else "default"
rows = [json.loads(l) for l in open(os.path.join(ROOT, "runs", run, "results.jsonl"))]
wins = [r for r in rows if r.get("kind") == "window_final" and r.get("lsh") and r["lsh"]["true_pairs"]]
idx = int(sys.argv[2]) if len(sys.argv) > 2 else len(wins) // 2
w = wins[idx]
print(f"run={run} window {w['window_start']} -> {w['window_end']}: active zones={w['lsh_window']['active_zones']}, "
      f"all pairs={w['lsh_window']['all_pairs']}, true similar pairs (J>=0.5)={w['lsh']['true_pairs']}")
for s in w["lsh_settings"]:
    print(f"  {s['bands']:>2} bands x {s['rows']:>2} rows: candidates={s['candidates']:>5} recall={s['recall']} "
          f"cand.precision={s['candidate_precision']} reduction={s['candidate_reduction']} lsh={s['lsh_latency_ms']}ms")
print(f"first candidate pairs of the default 20x5 setting ({w['lsh_window']['candidate_pairs_total']} in total):")
for p in w["lsh_candidate_pairs_sample"][:15]:
    print(f"   zones {p['zone_a']:>3} - {p['zone_b']:>3}   exact Jaccard={p['exact_jaccard']:.3f}   {'SIMILAR' if p['truly_similar'] else 'below 0.5'}")
