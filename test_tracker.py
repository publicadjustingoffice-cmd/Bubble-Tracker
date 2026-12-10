import os, tempfile, unittest, time
from unittest.mock import patch
TMP=tempfile.TemporaryDirectory(); os.environ['DATA_DIR']=TMP.name
import app

def sample(wallet=app.WALLET, micro=100000, log='Instruction: Buy', error=None):
    return {'blockTime':1700000000,'transaction':{'message':{'accountKeys':[{'pubkey':wallet}]}},'meta':{'err':error,'fee':5000,'preBalances':[1000000000],'postBalances':[1000000000-micro-5000], 'preTokenBalances':[], 'postTokenBalances':[{'accountIndex':1,'owner':wallet,'mint':'testMint','uiTokenAmount':{'amount':'100','decimals':2}}], 'logMessages':[log]}}

class TrackerTests(unittest.TestCase):
    def setUp(self):
        app.init()
        with app.db() as c:
            for table in ['kv','wallets','tx','trades','scans','alerts']: c.execute('DELETE FROM '+table)
        app.init()
    def test_micro_buy(self):
        trades,_=app.classify(sample()); self.assertEqual(trades,[('testMint','BUY','1.00','SOL','0.000100000')])
    def test_transfer_not_buy(self): self.assertEqual(app.classify(sample(log='Instruction: Transfer'))[0],[])
    def test_failed_not_buy(self): self.assertEqual(app.classify(sample(error={'error':1}))[0],[])
    def test_hundred_and_duplicate(self):
        with app.db() as c:
            for i in range(100): app.enqueue(c,f'sig{i}'); app.enqueue(c,f'sig{i}')
            rows=c.execute('SELECT * FROM tx').fetchall()
        self.assertEqual(len(rows),100)
        with patch.object(app,'rpc',return_value=sample()):
            for row in rows: app.process(row)
            app.process(rows[0])
        with app.db() as c: self.assertEqual(c.execute('SELECT COUNT(*) FROM trades').fetchone()[0],100)
    def test_cursor_paging_restart(self):
        app.put('initialized','1'); app.put('cursor','old')
        first=[{'signature':f's{i}'} for i in range(1000)]
        with patch.object(app,'rpc',side_effect=[first,[{'signature':'extra'},{'signature':'old'}]]): self.assertTrue(app.scan_once())
        self.assertEqual(app.get('cursor'),'s0')
        with patch.object(app,'rpc',return_value=[{'signature':'new'},{'signature':'s0'}]): self.assertTrue(app.scan_once())
        with app.db() as c: self.assertEqual(c.execute('SELECT COUNT(*) FROM tx').fetchone()[0],1002)
    def test_failed_scan_keeps_cursor(self):
        app.put('initialized','1');app.put('cursor','old')
        with patch.object(app,'rpc',side_effect=RuntimeError('rate limited')): self.assertFalse(app.scan_once())
        self.assertEqual(app.get('cursor'),'old')
        with app.db() as c: self.assertEqual(c.execute('SELECT ok FROM scans').fetchone()[0],0)
    def test_health_and_dashboard(self):
        self.assertEqual(app.health()[1],503)
        with patch.object(app,'rpc',return_value=[]): self.assertTrue(app.scan_once()); self.assertTrue(app.scan_once(app.SECOND))
        self.assertEqual(app.health()[1],200)
        self.assertEqual(app.status()['interval'],10)
        self.assertIn('Bubble',app.Path(app.__file__).with_name('dashboard.html').read_text())
    def test_retry(self):
        with app.db() as c: app.enqueue(c,'pending');row=c.execute('SELECT * FROM tx').fetchone()
        with patch.object(app,'rpc',return_value=None): app.process(row)
        with app.db() as c: row=c.execute('SELECT * FROM tx').fetchone();self.assertEqual(row['attempts'],1);self.assertGreater(row['next_try'],time.time())
    def test_wallets_and_same_signature(self):
        self.assertEqual(app.active_wallets(),[app.WALLET,app.SECOND]); self.assertTrue(app.valid_wallet(app.SECOND))
        with app.db() as c:
            app.enqueue(c,'shared',wallet=app.WALLET); app.enqueue(c,'shared',wallet=app.SECOND)
            rows=c.execute('SELECT * FROM tx').fetchall()
        for row in rows:
            with patch.object(app,'rpc',return_value=sample(row['wallet'])): app.process(row)
        d=app.status(); self.assertEqual(len(d['trades']),2); self.assertTrue(all(t['match'] for t in d['trades']))
    def test_independent_cursors(self):
        with patch.object(app,'rpc',side_effect=[[{'signature':'first'}],[{'signature':'second'}]]):
            self.assertTrue(app.scan_once()); self.assertTrue(app.scan_once(app.SECOND))
        self.assertEqual(app.get('cursor'),'first'); self.assertEqual(app.get('cursor',wallet=app.SECOND),'second')
    def test_pause_resume(self):
        app.change_wallet(app.SECOND,False); self.assertEqual(app.active_wallets(),[app.WALLET]); app.init(); self.assertEqual(app.active_wallets(),[app.WALLET]); app.change_wallet(app.SECOND,True); self.assertIn(app.SECOND,app.active_wallets())
        with self.assertRaises(ValueError): app.change_wallet('bad',True)
    def test_v1_migration(self):
        from pathlib import Path
        with tempfile.TemporaryDirectory() as d, patch.object(app,'DB',Path(d)/'old.db'):
            with app.db() as c:
                c.executescript("CREATE TABLE kv(k TEXT PRIMARY KEY,v TEXT); CREATE TABLE tx(sig TEXT PRIMARY KEY,slot INTEGER,blocktime INTEGER,state TEXT DEFAULT 'pending',attempts INTEGER DEFAULT 0,next_try REAL DEFAULT 0,reason TEXT DEFAULT '',seen REAL); INSERT INTO tx(sig,seen) VALUES('legacy',1);")
                c.execute("INSERT INTO kv VALUES('wallet',?)",(app.WALLET,)); c.execute("INSERT INTO kv VALUES('cursor','oldcursor')")
            app.init(); app.init(); self.assertEqual(app.get('cursor'),'oldcursor'); self.assertEqual(app.active_wallets(),[app.WALLET,app.SECOND])
            with app.db() as c: self.assertEqual(tuple(c.execute('SELECT wallet,sig FROM tx').fetchone()),(app.WALLET,'legacy'))
if __name__=='__main__':
    try: unittest.main(verbosity=2)
    finally: TMP.cleanup()
