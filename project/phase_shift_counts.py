"""按每批 32 条记录回放合成轨迹，分窗口比较热点切换时的命中差异。"""
import argparse
import csv
import json
from collections import Counter
from pathlib import Path

from kvtrace.cache import Cache
from kvtrace.haserve_dart import DartCache, released_cohorts


ROOT = Path(__file__).resolve().parents[1]
MIB = 1024 * 1024
HORIZON = 32
WINDOW = 32
CHANGES = (500, 1000, 1500)
FIELDS = ("MiB", "window", "requests", "both", "neither", "lru_only",
          "dart_only", "fifo", "lru", "lfu", "dart", "dart_minus_lru")


def update(counts, hits):
    fifo, lru, lfu, dart = hits
    counts["requests"] += 1
    if lru and dart:
        counts["both"] += 1
    elif lru:
        counts["lru_only"] += 1
    elif dart:
        counts["dart_only"] += 1
    else:
        counts["neither"] += 1
    for name, hit in zip(("fifo", "lru", "lfu", "dart"), hits):
        counts[name] += int(hit)
    counts["dart_minus_lru"] += int(dart) - int(lru)


def replay_file(path, tenant, mib, groups, reference):
    size = mib * MIB
    base = [Cache(p, size) for p in ("FIFO", "LRU", "LFU")]
    dart = DartCache(size)
    seen = 0
    with path.open(encoding="utf-8") as stream:
        events = (json.loads(line) for line in stream)
        for batch in released_cohorts(events, HORIZON):
            pending = Counter(e["block_id"] for e in batch)
            for e in batch:
                i = e["event_index"]
                if (e["workload"], e["tenant_id"], i) != ("phase_shift", tenant, seen):
                    raise ValueError(f"{path.name} 第 {seen + 1} 行的分组或序号不正确")
                key, length = e["block_id"], e["kv_bytes"]
                hits = [c.access(key, length) for c in base]
                hits.append(dart.access(key, length, pending))
                pending[key] -= 1
                # 序号 500 位于 480 至 511 这一批内。切换时不重建缓存或重分批。
                inside = any(start <= i < start + WINDOW for start in CHANGES)
                update(groups["transition" if inside else "other"], hits)
                update(groups["all"], hits)
                seen += 1
    if seen != 2000:
        raise ValueError(f"{path.name} 应有 2000 条记录，实际为 {seen}")
    for state in [*base, dart]:
        saved = reference[tenant, size, state.policy]
        for name, value in state.stats.items():
            if saved[name] != value:
                raise ValueError(f"{tenant} {mib} MiB {state.policy} {name} 与参考结果不符")


def compute(dataset, spark):
    recorded = json.loads(spark.read_text(encoding="utf-8"))["per_tenant"]
    reference = {(r["tenant_id"], r["budget_bytes"], r["policy"]): r
                 for r in recorded if r["workload"] == "phase_shift"}
    output = []
    for mib in (1, 2, 4):
        groups = {name: Counter() for name in ("all", "transition", "other")}
        for i in range(4):
            tenant = f"tenant-{i:02d}"
            replay_file(dataset / f"phase_shift-{tenant}.jsonl", tenant, mib, groups, reference)
        for name, counts in groups.items():
            row = {field: counts[field] for field in FIELDS}
            row.update(MiB=mib, window=name)
            output.append(row)
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", type=Path, default=ROOT / "dataset-v1")
    parser.add_argument("--reference", "--spark", dest="spark", type=Path, default=ROOT / ".runs/local/results.json")
    parser.add_argument("--output", type=Path, default=ROOT / ".runs/phase-shift-counts.csv")
    args = parser.parse_args()
    if not args.spark.is_file():
        parser.error("请先运行 python project/run_demo.py 或通过 --reference 传入四策略结果。")
    rows = compute(args.dataset, args.spark)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    print("MiB  范围          访问数  LRU命中  DART命中  净增命中")
    for r in rows:
        print(f'{r["MiB"]:>3}  {r["window"]:<11} {r["requests"]:>6} {r["lru"]:>8}'
              f' {r["dart"]:>9} {r["dart_minus_lru"]:>9}')
    print("已核对 4 个租户、3 档容量、4 种策略的全部参考计数。")
    print(args.output)


if __name__ == "__main__":
    main()
