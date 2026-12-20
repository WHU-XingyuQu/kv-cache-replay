#!/usr/bin/env python3
"""Small streaming Python oracle for checking the Spark aggregation result."""
import argparse, collections, hashlib, json
from pathlib import Path
from kvtrace.cache import evaluate_group, add_rates, COUNTERS

def analyze(dataset, budgets, evaluator=evaluate_group):
    manifest = json.loads((dataset/'manifest.json').read_text(encoding='utf8'))
    grouped = collections.defaultdict(lambda: {k: 0 for k in COUNTERS})
    tenants = []
    for shard in manifest['shards']:
        digest = hashlib.sha256()
        with (dataset/shard['file']).open('rb') as stream:
            def events():
                for raw in stream:
                    digest.update(raw)
                    yield json.loads(raw)
            group = evaluator(events(), budgets)
        assert digest.hexdigest() == shard['sha256'], shard['file']
        workload, tenant = shard['file'].split('-tenant-')
        tenant = 'tenant-' + tenant.split('.')[0]
        for row in group:
            tenants.append(add_rates(dict(row, workload=workload, tenant_id=tenant)))
            total = grouped[workload, row['policy'], row['budget_bytes']]
            for k in COUNTERS:
                if k == 'peak_resident_bytes':
                    total[k] = max(total[k], row[k])
                else:
                    total[k] += row[k]
    summary = [add_rates(dict(counters, workload=w, policy=p, budget_bytes=b))
               for (w,p,b), counters in sorted(grouped.items())]
    return {'summary': summary, 'per_tenant': sorted(tenants, key=lambda r:(r['workload'],r['tenant_id'],r['policy'],r['budget_bytes']))}

def canonical_bytes(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'))+'\n').encode('utf8')

if __name__ == '__main__':
    p=argparse.ArgumentParser();p.add_argument('--dataset',type=Path,required=True);p.add_argument('--output',type=Path,required=True)
    p.add_argument('--budgets',default='1048576,2097152,4194304');a=p.parse_args()
    result=analyze(a.dataset,[int(v) for v in a.budgets.split(',')]);data=canonical_bytes(result)
    a.output.parent.mkdir(parents=True,exist_ok=True);a.output.write_bytes(data)
    print(json.dumps({'summary_rows':len(result['summary']),'per_tenant_rows':len(result['per_tenant']),'sha256':hashlib.sha256(data).hexdigest()}))
