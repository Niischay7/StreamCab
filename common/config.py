"""Configuration loading with dotted-key overrides (used by every stage)."""
import argparse
import os
import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _coerce(v: str):
    return yaml.safe_load(v)


def load_config(path=None, overrides=None):
    path = path or os.path.join(ROOT, "config.yaml")
    with open(path) as f:
        cfg = yaml.safe_load(f)
    for item in overrides or []:
        k, v = item.split("=", 1)
        cur = cfg
        parts = k.split(".")
        for p in parts[:-1]:
            cur = cur.setdefault(p, {})
        cur[parts[-1]] = _coerce(v)
    return cfg


def stage_args(description):
    """Common CLI: --config FILE --run-id ID --run-dir DIR."""
    ap = argparse.ArgumentParser(description=description)
    ap.add_argument("--config", default=os.path.join(ROOT, "config.yaml"))
    ap.add_argument("--run-id", default="default")
    ap.add_argument("--run-dir", default=None, help="directory for logs/checkpoints (default runs/<run-id>)")
    ap.add_argument("--set", action="append", default=[], help="override config key=value")
    args = ap.parse_args()
    cfg = load_config(args.config, args.set)
    run_dir = args.run_dir or os.path.join(ROOT, "runs", args.run_id)
    os.makedirs(run_dir, exist_ok=True)
    return args, cfg, run_dir
