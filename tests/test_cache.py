import sys, unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'project'))
from kvtrace.cache import Cache,evaluate_sorted_partition

class CacheFixtures(unittest.TestCase):
    def replay(self,policy,sequence,capacity=3):
        c=Cache(policy,capacity)
        hits=[c.access(k,1) for k in sequence]
        self.assertLessEqual(c.resident,capacity)
        self.assertEqual(c.stats['requested_bytes'],c.stats['hit_bytes']+c.stats['fetched_bytes'])
        return c,hits
    def test_fifo_does_not_refresh_on_hit(self):
        # ABC A D A: FIFO evicts A; LRU evicts B.
        self.assertEqual(self.replay('FIFO','ABCADA')[1],[False,False,False,True,False,False])
        self.assertEqual(self.replay('LRU','ABCADA')[1],[False,False,False,True,False,True])
    def test_lfu_frequency_then_lru_tie_break(self):
        c,_=self.replay('LFU','ABA'+'C'+'D')
        self.assertEqual(set(c.entries),{'A','C','D'})
    def test_weighted_budget_and_oversize_bypass(self):
        for policy in ('FIFO','LRU','LFU'):
            c=Cache(policy,10);c.access('A',6);c.access('B',4)
            self.assertFalse(c.access('large',11));self.assertEqual(c.resident,10)
            c.access('C',7);self.assertEqual(c.resident,7);self.assertEqual(c.stats['evictions'],2)
    def test_fifo_belady_fixture(self):
        sequence='123412512345'
        self.assertEqual(self.replay('FIFO',sequence,3)[0].stats['hits'],3)
        self.assertEqual(self.replay('FIFO',sequence,4)[0].stats['hits'],2)
    def test_lfu_metadata_stays_bounded(self):
        c=Cache('LFU',4)
        for _ in range(10000):c.access('A',1)
        self.assertEqual(len(c.buckets),1)
        self.assertEqual(sum(map(len,c.buckets.values())),len(c.entries))
    def test_duplicate_event_is_rejected(self):
        rows=[dict(workload='w',tenant_id='t',event_index=0,block_id='A',kv_bytes=1)]*2
        with self.assertRaises(ValueError):list(evaluate_sorted_partition(rows,[3]))
if __name__=='__main__':unittest.main(verbosity=2)
