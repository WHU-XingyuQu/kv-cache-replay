#!/usr/bin/env python3
"""Run the four-policy experiment locally or on a prepared Spark cluster."""
import argparse
import functools
import hashlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path

from kvtrace.haserve_dart import evaluate_group
from reference_analysis import analyze, canonical_bytes

PROJECT = Path(__file__).resolve().parent
ROOT = PROJECT.parent
DATASET = ROOT / "dataset-v1"
RUNS = ROOT / ".runs"
POLICIES = ("FIFO", "LRU", "LFU", "HASERVE_DART")
WORKLOADS = ("chat_reuse", "context_scan", "phase_shift")
BUDGETS = (1048576, 2097152, 4194304)


def check_data():
    manifest = DATASET / "manifest.json"
    if not manifest.exists():
        subprocess.run([sys.executable, str(PROJECT / "generate_trace.py"),
                        "--output", str(DATASET)], check=True, stdout=subprocess.DEVNULL)
    meta = json.loads(manifest.read_text(encoding="utf-8"))
    if (meta["events_per_group"], meta["tenants"], meta["workloads"]) != (2000, 4, list(WORKLOADS)):
        raise ValueError("Use the default trace dimensions for the demo.")
    return meta


def save(path, data):
    temp = path.with_suffix(f".{os.getpid()}.tmp")
    temp.write_bytes(data)
    temp.replace(path)


def run(spark=False):
    if spark:
        from cluster import run as submit
        folder = submit("spark", haserve_horizon=32)
    else:
        started = time.monotonic()
        meta = check_data()
        result = analyze(DATASET, BUDGETS, functools.partial(evaluate_group, horizon=32))
        blob = canonical_bytes(result)
        folder = RUNS / "local"
        folder.mkdir(parents=True, exist_ok=True)
        record = {"events": meta["total_events"], "haserve_horizon": 32,
                  "summary_sha256": hashlib.sha256(blob).hexdigest(),
                  "elapsed_seconds": round(time.monotonic() - started, 3)}
        save(folder / "results.json", blob)
        save(folder / "run.json", canonical_bytes(record))
    return read_result(folder)


def read_result(folder):
    local = folder.name == "local"
    info = folder / ("run.json" if local else "spark-run.json")
    run = json.loads(info.read_text(encoding="utf-8"))
    data = (folder / "results.json").read_bytes()
    rows = json.loads(data)
    digest = hashlib.sha256(data).hexdigest()
    if (run["summary_sha256"] != digest or run["events"] != 24000 or run["haserve_horizon"] != 32
            or len(rows["summary"]) != 36 or len(rows["per_tenant"]) != 144):
        raise ValueError("Invalid result. Run the demo again.")
    if not local:
        reference = RUNS / "local/results.json"
        if reference.is_file() and data != reference.read_bytes():
            raise ValueError("Spark output differs from the local replay. Check the input dataset.")
    return {"engine": "Python" if local else "Spark", "events": run["events"],
            "elapsed_seconds": float(run["elapsed_seconds"]), "sha256": digest,
            "summary": rows["summary"]}


def report(result):
    print(f'{result["engine"]}    {result["events"]:,} requests    {result["elapsed_seconds"]:.3f} s')
    rates = {(r["workload"], r["budget_bytes"], r["policy"]): r["hit_rate"]
             for r in result["summary"]}
    print("Workload       MiB      FIFO       LRU       LFU      DART")
    for workload in WORKLOADS:
        for mib in (1, 2, 4):
            hits = [rates[workload, mib * 1048576, p] for p in POLICIES]
            print(f"{workload:13} {mib:4}" + "".join(f"{r:10.2%}" for r in hits))
    lru, dart = (rates["phase_shift", 1048576, p] for p in ("LRU", "HASERVE_DART"))
    print(f"Phase shift / 1 MiB: DART - LRU = {(dart-lru)*100:+.4f} percentage points")
    print("SHA256", result["sha256"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--spark", action="store_true", help="Use the prepared HDFS and Spark services")
    parser.add_argument("--last", action="store_true", help="Read the last output of the selected engine")
    args = parser.parse_args()
    try:
        target = RUNS / ("spark" if args.spark else "local")
        report(read_result(target) if args.last else run(args.spark))
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, RuntimeError) as exc:
        sys.exit(f"Replay failed: {exc}")
