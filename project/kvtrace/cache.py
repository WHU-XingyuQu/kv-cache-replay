"""Byte-budgeted cache policies; cache state is bounded by its resident entries."""
from collections import OrderedDict
from itertools import groupby

POLICIES = ('FIFO', 'LRU', 'LFU')
COUNTERS = ('accesses', 'hits', 'requested_bytes', 'hit_bytes', 'fetched_bytes',
            'evictions', 'evicted_bytes', 'bypassed', 'peak_resident_bytes')

class Cache:
    def __init__(self, policy, capacity):
        if policy not in POLICIES or capacity <= 0:
            raise ValueError('Expected FIFO/LRU/LFU and a positive byte capacity')
        self.policy, self.capacity = policy, int(capacity)
        self.entries = OrderedDict()
        self.buckets = {}
        self.resident = 0
        self.stats = {k: 0 for k in COUNTERS}

    def access(self, key, size):
        size = int(size)
        if size <= 0:
            raise ValueError('Block size must be positive')
        s = self.stats
        s['accesses'] += 1
        s['requested_bytes'] += size
        if key in self.entries:
            old_size, frequency = self.entries[key]
            if old_size != size:
                raise ValueError('A block identity changed its byte size')
            s['hits'] += 1
            s['hit_bytes'] += size
            if self.policy == 'LRU':
                self.entries.move_to_end(key)
            elif self.policy == 'LFU':
                bucket = self.buckets[frequency]
                del bucket[key]
                if not bucket:
                    del self.buckets[frequency]
                frequency += 1
                self.buckets.setdefault(frequency, OrderedDict())[key] = None
                self.entries[key] = (size, frequency)
            return True
        s['fetched_bytes'] += size
        if size > self.capacity:
            s['bypassed'] += 1
            return False
        while self.resident + size > self.capacity:
            if self.policy == 'LFU':
                freq = min(self.buckets)
                victim, _ = self.buckets[freq].popitem(last=False)
                if not self.buckets[freq]:
                    del self.buckets[freq]
                victim_size, _ = self.entries.pop(victim)
            else:
                _, (victim_size, _) = self.entries.popitem(last=False)
            self.resident -= victim_size
            s['evictions'] += 1
            s['evicted_bytes'] += victim_size
        self.entries[key] = (size, 1)
        if self.policy == 'LFU':
            self.buckets.setdefault(1, OrderedDict())[key] = None
        self.resident += size
        s['peak_resident_bytes'] = max(s['peak_resident_bytes'], self.resident)
        return False

def evaluate_group(events, budgets):
    states = [Cache(policy, budget) for policy in POLICIES for budget in budgets]
    last_index = -1
    for row in events:
        index = int(row['event_index'])
        if index <= last_index:
            raise ValueError('Events in a group must be strictly ordered and unique')
        last_index = index
        for cache in states:
            cache.access(row['block_id'], row['kv_bytes'])
    return [{'policy': c.policy, 'budget_bytes': c.capacity, **c.stats} for c in states]

def evaluate_sorted_partition(rows, budgets):
    def key(row):
        return row['workload'], row['tenant_id']
    previous = None
    for (workload, tenant), events in groupby(rows, key):
        if previous is not None and (workload, tenant) <= previous:
            raise ValueError('A Spark partition must be sorted by workload and tenant')
        previous = (workload, tenant)
        for result in evaluate_group(events, budgets):
            yield {'workload': workload, 'tenant_id': tenant, **result}

def add_rates(row):
    row = dict(row)
    row['hit_rate'] = round(row['hits'] / row['accesses'], 8) if row['accesses'] else 0.0
    row['byte_hit_rate'] = round(row['hit_bytes'] / row['requested_bytes'], 8) if row['requested_bytes'] else 0.0
    return row
