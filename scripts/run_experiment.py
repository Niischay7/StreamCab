"""Run ONE complete experiment: fresh topics -> final consumer + Stage 3/2/1 -> producer -> drain -> summary.

examples
  scripts/run_experiment.py --run-id default                            # config.yaml as is
  scripts/run_experiment.py --run-id P1 --partitions 1 --consumers 1
  scripts/run_experiment.py --run-id K2 --key none
  scripts/run_experiment.py --run-id restart --restart-stage2 --restart-at 0.4 --restart-down-sec 10
"""
import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from common.config import load_config
from common.kafka_utils import recreate_topics, end_offsets

PY = os.path.join(ROOT, ".venv", "bin", "python")
if not os.path.exists(PY):
    PY = sys.executable


def log(msg):
    print(f"[run] {time.strftime('%H:%M:%S')} {msg}", flush=True)


def kill_leftovers():
    for pat in ("stage1_clean_bloom/stage1.py", "stage2_stream_analytics/stage2.py", "stage3_lsh/stage3.py",
                "final_consumer/final_consumer.py", "producer/producer.py"):
        subprocess.run(["pkill", "-f", pat], capture_output=True)
    time.sleep(1.5)


def spawn(script, run_id, run_dir, cfg_path, name, append=False):
    lf = open(os.path.join(run_dir, f"{name}.log"), "ab" if append else "wb")
    p = subprocess.Popen([PY, os.path.join(ROOT, script), "--config", cfg_path, "--run-id", run_id, "--run-dir", run_dir],
                         stdout=lf, stderr=subprocess.STDOUT, cwd=ROOT, start_new_session=True)
    return p


def wait_for(path, timeout, proc=None):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if os.path.exists(path):
            return True
        if proc is not None and proc.poll() is not None:
            return False
        time.sleep(0.5)
    return False


def last_jsonl(path):
    try:
        with open(path, "rb") as f:
            f.seek(0, 2)
            size = f.tell()
            f.seek(max(0, size - 4000))
            lines = f.read().decode(errors="ignore").strip().split("\n")
        return json.loads(lines[-1])
    except Exception:
        return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--partitions", type=int)
    ap.add_argument("--consumers", type=int)
    ap.add_argument("--key", choices=["pickup_zone", "none"])
    ap.add_argument("--rate", type=float)
    ap.add_argument("--max-events", type=int)
    ap.add_argument("--set", action="append", default=[], help="extra config override key=value")
    ap.add_argument("--restart-stage2", action="store_true")
    ap.add_argument("--restart-at", type=float, default=0.4, help="fraction of the producer run at which Stage 2 is killed")
    ap.add_argument("--restart-down-sec", type=float, default=10.0)
    ap.add_argument("--timeout", type=float, default=900)
    args = ap.parse_args()

    run_id = args.run_id
    run_dir = os.path.join(ROOT, "runs", run_id)
    if os.path.exists(run_dir):
        shutil.rmtree(run_dir)
    os.makedirs(run_dir)
    over = list(args.set)
    for key, val in (("partitions", args.partitions), ("consumers", args.consumers), ("key_mode", args.key),
                     ("producer_rate", args.rate), ("max_events", args.max_events)):
        if val is not None:
            over.append(f"{key}={val}")
    cfg = load_config(overrides=over)
    cfg_path = os.path.join(run_dir, "config.yaml")
    with open(cfg_path, "w") as f:
        yaml.safe_dump(cfg, f, sort_keys=False)
    log(f"run '{run_id}': partitions={cfg['partitions']} consumers={cfg['consumers']} key={cfg['key_mode']} "
        f"rate={cfg['producer_rate']} events={cfg['max_events']}")

    kill_leftovers()
    recreate_topics(cfg)
    log("topics recreated (taxi.raw/clean: %d partitions, taxi.metrics/lsh: 1)" % cfg["partitions"])

    procs = {}
    procs["final"] = spawn("final_consumer/final_consumer.py", run_id, run_dir, cfg_path, "final_consumer")
    procs["stage3"] = spawn("stage3_lsh/stage3.py", run_id, run_dir, cfg_path, "stage3")
    procs["stage2"] = spawn("stage2_stream_analytics/stage2.py", run_id, run_dir, cfg_path, "stage2")
    procs["stage1"] = spawn("stage1_clean_bloom/stage1.py", run_id, run_dir, cfg_path, "stage1")
    for s in ("stage1", "stage2", "stage3"):
        if not wait_for(os.path.join(run_dir, f"{s}.ready"), 240, procs[s]):
            log(f"ERROR: {s} did not start, see {run_dir}/{s}.log")
            kill_leftovers()
            sys.exit(1)
    log("all stages ready -> starting producer")

    restart_info = {}
    stop_watch = threading.Event()

    def restart_watcher():
        N = int(cfg["max_events"])
        pp = os.path.join(run_dir, "producer_progress.json")
        while not stop_watch.is_set():
            try:
                prog = json.load(open(pp))
            except Exception:
                prog = None
            if prog and prog["unique_done"] >= args.restart_at * N:
                b = last_jsonl(os.path.join(run_dir, "stage2_batches.jsonl")) or {}
                restart_info["before_kill"] = {"stage2_events": b.get("events_total"), "lag_clean": b.get("lag_clean"),
                                               "producer_unique_done": prog["unique_done"], "t": time.time(),
                                               "last_batch_id": b.get("batch_id")}
                log(f"KILL -9 Stage 2 at {prog['unique_done']}/{N} (events processed {b.get('events_total')}, lag {b.get('lag_clean')})")
                os.killpg(procs["stage2"].pid, signal.SIGKILL)
                procs["stage2"].wait()
                time.sleep(args.restart_down_sec)
                from common.kafka_utils import end_offsets as eo
                restart_info["lag_at_restart"] = sum(eo(cfg, cfg["topics"]["clean"]).values()) - (b.get("events_total") or 0)
                restart_info["t_restart"] = time.time()
                procs["stage2"] = spawn("stage2_stream_analytics/stage2.py", run_id, run_dir, cfg_path, "stage2", append=True)
                log("Stage 2 restarted with the same checkpoint + state directory")
                return
            time.sleep(0.5)

    if args.restart_stage2:
        threading.Thread(target=restart_watcher, daemon=True).start()

    t_prod = time.time()
    prod = subprocess.run([PY, os.path.join(ROOT, "producer/producer.py"), "--config", cfg_path, "--run-id", run_id,
                           "--run-dir", run_dir], cwd=ROOT, stdout=open(os.path.join(run_dir, "producer.log"), "wb"),
                          stderr=subprocess.STDOUT)
    t_prod_end = time.time()
    log(f"producer finished (exit {prod.returncode}) in {t_prod_end - t_prod:.1f}s")
    stop_watch.set()

    # wait for stages 2/3 to idle-flush after the last event
    deadline = time.time() + args.timeout
    ok = False
    while time.time() < deadline:
        f2, f3 = os.path.join(run_dir, "stage2.flushed"), os.path.join(run_dir, "stage3.flushed")
        if os.path.exists(f2) and os.path.exists(f3) and os.path.getmtime(f2) > t_prod_end and os.path.getmtime(f3) > t_prod_end:
            ok = True
            break
        for n, p in procs.items():
            if p.poll() is not None and n != "stage2":
                log(f"WARNING: {n} exited with {p.returncode}")
        time.sleep(1)
    log("drained and flushed" if ok else "TIMEOUT while waiting for flush")
    time.sleep(6)                                    # let the final consumer read the last window results
    offsets = {"raw": end_offsets(cfg, cfg["topics"]["raw"]), "clean": end_offsets(cfg, cfg["topics"]["clean"])}
    with open(os.path.join(run_dir, "topic_offsets.json"), "w") as f:
        json.dump(offsets, f)
    procs["final"].send_signal(signal.SIGTERM)
    time.sleep(3)
    for n in ("stage1", "stage2", "stage3", "final"):
        try:
            os.killpg(procs[n].pid, signal.SIGKILL)
        except Exception:
            pass
    if restart_info:
        with open(os.path.join(run_dir, "restart_info.json"), "w") as f:
            json.dump(restart_info, f, indent=2)
    subprocess.run([PY, os.path.join(ROOT, "scripts/summarize.py"), run_id], cwd=ROOT)
    log(f"done. results: runs/{run_id}/results.jsonl, results/experiment_summary.csv")


if __name__ == "__main__":
    main()
