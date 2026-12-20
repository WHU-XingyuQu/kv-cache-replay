"""HAServe v2 DART retention on a depth-one abstract prefix tree, FIFO admission.

Experiment arrival protocol: consecutive H requests are released simultaneously.
Only the current released cohort supplies demand; the next cohort is not read
until this one drains. Cache residency carries across cohorts. No service-time
or neural-inference model is involved in this retention experiment.
"""
from collections import Counter,OrderedDict
from itertools import groupby,islice
from .cache import Cache,POLICIES,COUNTERS

POLICY='HASERVE_DART'
ALL_POLICIES=(*POLICIES,POLICY)

class DartCache:
    def __init__(self,capacity):
        if int(capacity)<=0:raise ValueError('Expected a positive byte capacity')
        self.policy=POLICY;self.capacity=int(capacity);self.entries=OrderedDict()
        self.resident=0;self.stats={k:0 for k in COUNTERS}

    def access(self,key,size,pending):
        size=int(size)
        if size<=0:raise ValueError('Block size must be positive')
        if pending.get(key,0)<=0:raise ValueError('Current request must have arrived')
        s=self.stats;s['accesses']+=1;s['requested_bytes']+=size
        if key in self.entries:
            if self.entries[key]!=size:raise ValueError('A block identity changed its byte size')
            s['hits']+=1;s['hit_bytes']+=size;self.entries.move_to_end(key);return True
        s['fetched_bytes']+=size
        if size>self.capacity:s['bypassed']+=1;return False
        while self.resident+size>self.capacity:
            # HAServe Eq.(5): only g is nonzero for other reclaimable leaves
            # in this serial one-block FIFO case (a=n=0). All anchors are soft:
            # even demanded leaves are reclaimable when allocation needs space.
            # Recompute all keys from the current frozen demand, with LRU ties.
            victim=min(self.entries,key=lambda k:pending.get(k,0))
            victim_size=self.entries.pop(victim);self.resident-=victim_size
            s['evictions']+=1;s['evicted_bytes']+=victim_size
        self.entries[key]=size;self.resident+=size
        s['peak_resident_bytes']=max(s['peak_resident_bytes'],self.resident)
        return False

def released_cohorts(events,horizon):
    if not 1<=horizon<=256:raise ValueError('horizon must be between 1 and 256')
    source=iter(events);last=-1
    while True:
        cohort=list(islice(source,horizon))
        if not cohort:return
        for row in cohort:
            index=int(row['event_index'])
            if index<=last:raise ValueError('Events in a group must be strictly ordered and unique')
            last=index
        yield cohort

def evaluate_group(events,budgets,horizon=32):
    states=[Cache(p,b) for p in POLICIES for b in budgets]
    darts=[DartCache(b) for b in budgets]
    for cohort in released_cohorts(events,horizon):
        pending=Counter(row['block_id'] for row in cohort)
        for row in cohort:
            for cache in states:cache.access(row['block_id'],row['kv_bytes'])
            for cache in darts:cache.access(row['block_id'],row['kv_bytes'],pending)
            pending[row['block_id']]-=1
            if pending[row['block_id']]==0:del pending[row['block_id']]
        assert not pending
    return [{'policy':c.policy,'budget_bytes':c.capacity,**c.stats} for c in [*states,*darts]]

def evaluate_sorted_partition(rows,budgets,horizon=32):
    previous=None
    for (workload,tenant),events in groupby(rows,lambda r:(r['workload'],r['tenant_id'])):
        if previous is not None and (workload,tenant)<=previous:raise ValueError('Partition must be sorted by workload and tenant')
        previous=(workload,tenant)
        for r in evaluate_group(events,budgets,horizon):yield {'workload':workload,'tenant_id':tenant,**r}
