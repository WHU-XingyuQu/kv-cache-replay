#!/usr/bin/env python3
"""Streaming local cross-check for the Spark HAServe-DART retention experiment."""
import argparse,functools,hashlib,json
from pathlib import Path
from reference_analysis import analyze,canonical_bytes
from kvtrace.haserve_dart import evaluate_group
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--dataset',required=True,type=Path)
    p.add_argument('--output',required=True,type=Path);p.add_argument('--horizon',default=32,type=int);a=p.parse_args()
    result=analyze(a.dataset,[1048576,2097152,4194304],functools.partial(evaluate_group,horizon=a.horizon))
    data=canonical_bytes(result)
    a.output.parent.mkdir(exist_ok=True,parents=True);a.output.write_bytes(data)
    print(json.dumps({'sha256':hashlib.sha256(data).hexdigest(),'summary_rows':len(result['summary']),'per_tenant_rows':len(result['per_tenant']),'horizon':a.horizon}))
