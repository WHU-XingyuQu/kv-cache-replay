#!/usr/bin/env python3
"""Generate deterministic, synthetic cache access traces."""
import argparse, hashlib, json, random
from pathlib import Path

WORKLOADS = ('chat_reuse', 'context_scan', 'phase_shift')
def main():
    p = argparse.ArgumentParser()
    p.add_argument('--output', type=Path, required=True)
    p.add_argument('--events-per-group', type=int, default=2000)
    p.add_argument('--tenants', type=int, default=4)
    p.add_argument('--seed', type=int, default=42)
    a = p.parse_args()
    if not 20 <= a.events_per_group <= 1000000 or not 1 <= a.tenants <= 128:
        p.error('Use 20–1,000,000 events per group and 1–128 tenants')
    a.output.mkdir(parents=True, exist_ok=True)
    if any(a.output.iterdir()):
        p.error('Output directory must be empty; choose a new dataset directory')
    manifest = {'data_origin': 'synthetic',
                'seed': a.seed, 'events_per_group': a.events_per_group,
                'tenants': a.tenants, 'workloads': list(WORKLOADS), 'shards': []}
    for wi, workload in enumerate(WORKLOADS):
        for tenant in range(a.tenants):
            rng = random.Random(a.seed + wi * 10000 + tenant)
            f = a.output / f'{workload}-tenant-{tenant:02d}.jsonl'
            digest, count_bytes = hashlib.sha256(), 0
            with f.open('wb') as stream:
                for i in range(a.events_per_group):
                    if workload == 'chat_reuse':
                        block = rng.randrange(8) if rng.random() < 0.82 else 8 + rng.randrange(120)
                    elif workload == 'context_scan':
                        block = i % 64 if (i // 64) % 3 == 0 else rng.randrange(6)
                    else:
                        phase = (i // max(1, a.events_per_group // 4)) % 4
                        block = phase * 24 + rng.randrange(8) if rng.random() < 0.88 else rng.randrange(128)
                    row = {'workload': workload, 'tenant_id': f'tenant-{tenant:02d}',
                           'event_index': i, 'timestamp_ms': i * 10,
                           'block_id': f'block-{block:03d}',
                           'kv_bytes': (1 + (block % 3)) * 131072}
                    data = (json.dumps(row, separators=(',', ':'), ensure_ascii=False) + '\n').encode('utf8')
                    stream.write(data);digest.update(data);count_bytes += len(data)
            manifest['shards'].append({'file': f.name, 'events': a.events_per_group,
                                       'bytes': count_bytes, 'sha256': digest.hexdigest()})
    manifest['total_events'] = len(manifest['shards']) * a.events_per_group
    manifest['total_bytes'] = sum(s['bytes'] for s in manifest['shards'])
    (a.output/'manifest.json').write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding='utf8')
    print(json.dumps({'events': manifest['total_events'], 'bytes': manifest['total_bytes'], 'shards': len(manifest['shards'])}, ensure_ascii=False))
if __name__ == '__main__':
    main()
