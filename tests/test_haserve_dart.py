import random,sys,unittest
from collections import Counter
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'project'))
from kvtrace.cache import evaluate_group as old_replay
from kvtrace.haserve_dart import DartCache,evaluate_group,released_cohorts

class DartFixtures(unittest.TestCase):
    def rows(self,seq):
        return [dict(event_index=i,block_id=k,kv_bytes=1) for i,k in enumerate(seq)]
    def test_current_demand_beats_recency(self):
        c=DartCache(2)
        c.access('A',1,Counter(A=1));c.access('B',1,Counter(B=1))
        c.access('C',1,Counter(A=1,C=1))
        self.assertEqual(list(c.entries),['A','C'])
    def test_global_demand_drop_is_seen(self):
        c=DartCache(2)
        c.access('A',1,Counter(A=1));c.access('B',1,Counter(B=1))
        c.access('C',1,Counter(B=1,C=1));self.assertNotIn('A',c.entries)
    def test_no_unreleased_cohort_is_consumed(self):
        seen=[]
        def source():
            for r in self.rows('ABCDEFG'):seen.append(r['block_id']);yield r
        batches=released_cohorts(source(),3)
        self.assertEqual([r['block_id'] for r in next(batches)],list('ABC'))
        self.assertEqual(seen,list('ABC'))
    def test_horizon_one_matches_lru(self):
        rng=random.Random(42);rows=self.rows([str(rng.randrange(20)) for _ in range(500)])
        old=old_replay(iter(rows),[1,3,7]);new=evaluate_group(iter(rows),[1,3,7],1)
        for b in [1,3,7]:
            a=next(r for r in old if r['policy']=='LRU' and r['budget_bytes']==b)
            z=next(r for r in new if r['policy']=='HASERVE_DART' and r['budget_bytes']==b)
            self.assertEqual({k:v for k,v in a.items() if k!='policy'},{k:v for k,v in z.items() if k!='policy'})
    def test_existing_three_policies_unchanged(self):
        rows=self.rows('ABCADABEFACABAD');old=old_replay(iter(rows),[2,3])
        new=[r for r in evaluate_group(iter(rows),[2,3],4) if r['policy']!='HASERVE_DART']
        self.assertEqual(old,new)
    def test_soft_anchors_can_yield_for_allocation(self):
        c=DartCache(4);c.access('A',3,Counter(A=1));c.access('B',3,Counter(A=5,B=1))
        self.assertEqual(list(c.entries),['B']);self.assertEqual(c.resident,3)
        c.access('large',5,Counter(large=1));self.assertEqual(c.resident,3)
    def test_demand_metadata_bounded_after_many_hits(self):
        rows=self.rows('A'*10000);r=evaluate_group(iter(rows),[1],32)
        d=next(x for x in r if x['policy']=='HASERVE_DART');self.assertEqual(d['hits'],9999)
        self.assertEqual(d['peak_resident_bytes'],1)
if __name__=='__main__':unittest.main(verbosity=2)
