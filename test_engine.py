import time, unittest
from engine import Engine,Settings
class TestEngine(unittest.TestCase):
    def test_cost(self):
        e=Engine(); e.open('buy',100,100.1,1,1)
        self.assertAlmostEqual(e.pnl(e.positions[0],100,100.1),-.23)
        e=Engine();e.open('sell',100,100.1,1,1)
        self.assertAlmostEqual(e.pnl(e.positions[0],100,100.1),-.23)
    def test_timeout(self):
        e=Engine();e.open('buy',100,100.1,1,3);e.tick(100,100.1,5.1)
        self.assertEqual(e.count,3);self.assertEqual(len(e.positions),0)
        self.assertEqual(e.history[0]['reason'],'Time exit')
    def test_no_entries_when_stopped(self):
        e=Engine();base=time.monotonic()
        for i in range(30):e.tick(100+i*.12,100.1+i*.12,base+0.1+i*.1)
        self.assertEqual(len(e.positions),0)
    def test_entry_cap(self):
        e=Engine();base=time.monotonic();e.tick(100,100.1,base);e.command('start')
        for i in range(30):
            e.tick(100+i*.08,100.1+i*.08,base+0.1+i*.1)
            self.assertLessEqual(len(e.positions),8)
        self.assertTrue(e.count+len(e.positions)>0)
    def test_both_sides(self):
        for sign,side in [(1,'buy'),(-1,'sell')]:
            e=Engine();base=time.monotonic();e.tick(100,100.1,base);e.command('start')
            for i in range(10): e.tick(100+sign*i*.1,100.1+sign*i*.1,base+0.1+i*.1)
            self.assertTrue(e.positions or e.history);self.assertTrue(all(p['side']==side for p in list(e.positions)+list(e.history)))
    def test_emergency(self):
        e=Engine();e.open('buy',100,100.1,1,3);e.command('flatten');self.assertTrue(e.emergency);e.tick(100,100.1,2)
        self.assertEqual(len(e.positions),0);self.assertEqual(e.mode,'stopped')
    def test_invalid(self):
        with self.assertRaises(ValueError):Settings(initial=8,maximum=3).validate()
        with self.assertRaises(ValueError):Settings(lot=float('nan')).validate()
    def test_spread_filter(self):
        e=Engine();base=time.monotonic();e.tick(100,100.1,base);e.command('start')
        for i in range(20):e.tick(100+i*.12,101+i*.12,base+0.1+i*.1)
        self.assertEqual(len(e.positions),0)
    def test_requires_fresh_quote(self):
        e=Engine()
        with self.assertRaises(ValueError): e.command('start')
        e.tick(100,100.1,time.monotonic()-10)
        with self.assertRaises(ValueError): e.command('start')
    def test_take_profit(self):
        e=Engine();t=time.monotonic();e.tick(100,100.1,t);e.open('buy',98,98.1,t,1)
        e.command('profit');self.assertEqual(e.count,1);self.assertFalse(e.positions)
if __name__=='__main__':unittest.main()
