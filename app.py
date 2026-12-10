import os, time, json, sqlite3, threading, logging, hmac
from collections import defaultdict
from contextlib import contextmanager
from decimal import Decimal
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import requests, websocket
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import base64

WALLET=os.getenv('WALLET','2fg5QD1eD7rzNNCsvnhmXFm5hqNgwTTG8p7kQ6f3rx6f')
SECOND='5B52w1ZW9tuwUduueP5J7HXz5AcGfruGoX6YoAudvyxG'
RPC=os.getenv('RPC_URL','https://solana-rpc.publicnode.com')
WS=os.getenv('WS_URL','wss://solana-rpc.publicnode.com')
INTERVAL=max(2,int(os.getenv('SCAN_SECONDS','10')))
TOKEN=os.getenv('TELEGRAM_BOT_TOKEN',''); CHAT=os.getenv('TELEGRAM_CHAT_ID','')
PASSWORD=os.getenv('DASHBOARD_PASSWORD','')
DATA=Path(os.getenv('DATA_DIR','./data')); DATA.mkdir(parents=True,exist_ok=True)
DB=DATA/'bubble.db'; START=time.time(); STOP=threading.Event()
WSOL='So11111111111111111111111111111111111111112'
QUOTES={WSOL:'SOL','EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v':'USDC','Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB':'USDT'}
logging.basicConfig(level=logging.INFO,format='%(asctime)s %(message)s')


@contextmanager
def db():
    c=sqlite3.connect(DB,timeout=30); c.row_factory=sqlite3.Row
    try:
        with c: yield c
    finally: c.close()

def init():
    with db() as c:
        c.execute('PRAGMA journal_mode=WAL')
        c.execute('BEGIN IMMEDIATE')
        c.execute('CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY,v TEXT)')
        c.execute('CREATE TABLE IF NOT EXISTS wallets(address TEXT PRIMARY KEY, active INTEGER NOT NULL DEFAULT 1)')
        old=c.execute("SELECT v FROM kv WHERE k='wallet'").fetchone()
        legacy=old[0] if old else WALLET
        schemas={
            'tx': "wallet TEXT NOT NULL,sig TEXT,slot INTEGER,blocktime INTEGER,state TEXT DEFAULT 'pending',attempts INTEGER DEFAULT 0,next_try REAL DEFAULT 0,reason TEXT DEFAULT '',seen REAL,PRIMARY KEY(wallet,sig)",
            'trades': 'wallet TEXT NOT NULL,sig TEXT,mint TEXT,side TEXT,amount TEXT,quote TEXT,spent TEXT,ts REAL,notified INTEGER DEFAULT 0,PRIMARY KEY(wallet,sig,mint,side)',
            'scans': 'id INTEGER PRIMARY KEY,wallet TEXT NOT NULL,started REAL,finished REAL,ok INTEGER,found INTEGER,detail TEXT'}
        for name,schema in schemas.items():
            cols=[r[1] for r in c.execute('PRAGMA table_info('+name+')')]
            if cols and 'wallet' not in cols:
                c.execute(f'ALTER TABLE {name} RENAME TO {name}_v1')
                c.execute(f'CREATE TABLE {name}({schema})')
                fields=','.join(cols)
                c.execute(f'INSERT INTO {name}(wallet,{fields}) SELECT ?,{fields} FROM {name}_v1',(legacy,))
                c.execute(f'DROP TABLE {name}_v1')
            elif not cols: c.execute(f'CREATE TABLE {name}({schema})')
        c.execute('CREATE TABLE IF NOT EXISTS alerts(id INTEGER PRIMARY KEY,ts REAL,kind TEXT,detail TEXT,ok INTEGER)')
        c.execute('CREATE INDEX IF NOT EXISTS scan_wallet_idx ON scans(wallet,finished)')
        c.execute('CREATE INDEX IF NOT EXISTS tx_pending_idx ON tx(state,next_try,seen)')
        c.execute('CREATE INDEX IF NOT EXISTS trade_match_idx ON trades(mint,side,ts,wallet)')
        if not c.execute("SELECT 1 FROM kv WHERE k='v2_seeded'").fetchone():
            for w in dict.fromkeys([legacy,WALLET,SECOND]): c.execute('INSERT OR IGNORE INTO wallets(address) VALUES(?)',(w,))
            for k in ('cursor','initialized','ws','last_ws_event'):
                r=c.execute('SELECT v FROM kv WHERE k=?',(k,)).fetchone()
                if r: c.execute('INSERT OR IGNORE INTO kv VALUES(?,?)',(legacy+':'+k,r[0]))
            c.execute("INSERT INTO kv VALUES('v2_seeded','1')")

def get(k,default='',wallet=WALLET):
    with db() as c:
        row=c.execute('SELECT v FROM kv WHERE k=?',(wallet+':'+k,)).fetchone(); return row[0] if row else default

def put(k,v,wallet=WALLET):
    with db() as c: c.execute('INSERT INTO kv VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v',(wallet+':'+k,str(v)))

def active_wallets():
    with db() as c: return [r[0] for r in c.execute('SELECT address FROM wallets WHERE active=1 ORDER BY rowid')]

def valid_wallet(w):
    alphabet='123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'
    if not isinstance(w,str) or not 32<=len(w)<=44 or any(ch not in alphabet for ch in w): return False
    n=0
    for ch in w: n=n*58+alphabet.index(ch)
    return (n.bit_length()+7)//8+len(w)-len(w.lstrip('1'))==32

def change_wallet(w,enabled):
    if not valid_wallet(w): raise ValueError('Invalid Solana address')
    with db() as c:
        c.execute('BEGIN IMMEDIATE')
        active=c.execute('SELECT COUNT(*) FROM wallets WHERE active=1').fetchone()[0]
        prev=c.execute('SELECT active FROM wallets WHERE address=?',(w,)).fetchone()
        if enabled and active>=10 and not (prev and prev[0]): raise ValueError('Maximum 10 active wallets')
        if not enabled and prev and prev[0] and active<=1: raise ValueError('Keep at least one wallet active')
        if enabled: c.execute('INSERT INTO wallets(address,active) VALUES(?,1) ON CONFLICT(address) DO UPDATE SET active=1',(w,))
        else: c.execute('UPDATE wallets SET active=0 WHERE address=?',(w,))

def rpc(method,params):
    r=requests.post(RPC,json={'jsonrpc':'2.0','id':1,'method':method,'params':params},timeout=12); r.raise_for_status(); j=r.json()
    if 'error' in j: raise RuntimeError(str(j['error']))
    return j['result']

def enqueue(c,sig,slot=None,bt=None,wallet=WALLET):
    return c.execute('INSERT OR IGNORE INTO tx(wallet,sig,slot,blocktime,seen) VALUES(?,?,?,?,?)',(wallet,sig,slot,bt,time.time())).rowcount

def scan_once(wallet=WALLET):
    started=time.time(); found=0; ok=0; detail=''
    try:
        cursor=get('cursor',wallet=wallet); initialized=get('initialized',wallet=wallet)=='1'; before=None; head=None; anchor=not cursor; pages=0
        while True:
            cfg={'commitment':'confirmed','limit':1000 if initialized else 1}
            if before: cfg['before']=before
            rows=rpc('getSignaturesForAddress',[wallet,cfg]); pages+=1
            if head is None and rows: head=rows[0]['signature']
            if not initialized:
                # First start establishes a baseline; subsequent starts use the saved cursor.
                with db() as c:
                    c.execute("INSERT OR REPLACE INTO kv VALUES(?,?)",(wallet+':cursor',head or '')); c.execute("INSERT OR REPLACE INTO kv VALUES(?,'1')",(wallet+':initialized',))
                detail='Initial baseline established'; break
            with db() as c:
                for row in rows:
                    if row['signature']==cursor: anchor=True; break
                    found+=enqueue(c,row['signature'],row.get('slot'),row.get('blockTime'),wallet)
            if cursor and anchor: break
            if len(rows)<cfg['limit']: break
            before=rows[-1]['signature']
            if pages>=100: raise RuntimeError('Backfill exceeded 100 pages; cursor not advanced')
        if initialized:
            if cursor and not anchor: raise RuntimeError('Previous cursor absent from RPC history; possible gap; cursor not advanced')
            if head: put('cursor',head,wallet)
            detail=f'{pages} page(s); new signatures: {found}'
        ok=1
    except Exception as e: detail=str(e)[:350]; logging.warning('Scan: %s',detail)
    finally:
        with db() as c: c.execute('INSERT INTO scans(wallet,started,finished,ok,found,detail) VALUES(?,?,?,?,?,?)',(wallet,started,time.time(),ok,found,detail))
    return ok

def poll_loop(wallet,stop):
    deadline=time.monotonic()
    while not STOP.is_set() and not stop.is_set():
        scan_once(wallet); deadline+=INTERVAL
        if deadline<time.monotonic(): deadline=time.monotonic()
        stop.wait(max(0,deadline-time.monotonic()))

def ws_loop(wallet,stop):
    while not STOP.is_set() and not stop.is_set():
        try:
            def on_open(w):
                w.send(json.dumps({'jsonrpc':'2.0','id':1,'method':'logsSubscribe','params':[{'mentions':[wallet]},{'commitment':'confirmed'}]}))
            def on_message(w,msg):
                if stop.is_set(): w.close(); return
                j=json.loads(msg)
                if j.get('id')==1:
                    if 'error' in j: w.close(); return
                    put('ws','connected',wallet); return
                if j.get('method')=='logsNotification':
                    result=j['params']['result']; value=result['value']
                    with db() as c: enqueue(c,value['signature'],result['context']['slot'],wallet=wallet)
                    put('last_ws_event',time.time(),wallet)
            def on_close(*args): put('ws','disconnected',wallet)
            def on_error(w,e): put('ws','disconnected',wallet); logging.warning('WebSocket: %s',e)
            ws=websocket.WebSocketApp(WS,on_open=on_open,on_message=on_message,on_close=on_close,on_error=on_error)
            done=threading.Event()
            def watch():
                while not done.wait(.5):
                    if stop.is_set() or STOP.is_set(): ws.close(); return
            threading.Thread(target=watch,daemon=True).start()
            try: ws.run_forever(ping_interval=20,ping_timeout=8)
            finally: done.set()
        except Exception as e: logging.warning('WebSocket: %s',e)
        put('ws','disconnected',wallet); stop.wait(3)

def supervisor():
    running={}
    while not STOP.is_set():
        active=set(active_wallets())
        for w,(stop,threads) in list(running.items()):
            if w not in active: stop.set()
            if stop.is_set() and not any(t.is_alive() for t in threads): del running[w]
        for w in active-running.keys():
            stop=threading.Event(); put('ws','connecting',w)
            threads=[threading.Thread(target=fn,args=(w,stop),daemon=True) for fn in (poll_loop,ws_loop)]
            running[w]=(stop,threads)
            for t in threads: t.start()
        STOP.wait(1)
    for stop,_ in running.values(): stop.set()

def classify(t,wallet=WALLET):
    """Conservative net-balance inference, not a per-instruction DEX decoder."""
    meta=t.get('meta') or {}; msg=t.get('transaction',{}).get('message',{})
    if meta.get('err') is not None: return [],'failed transaction'
    keys=[k if isinstance(k,str) else k.get('pubkey') for k in msg.get('accountKeys',[])]
    if wallet not in keys: return [],'wallet not in parsed keys'
    i=keys.index(wallet); balances=defaultdict(Decimal)
    # Owner may be omitted for closed accounts; infer it from the matching pre/post index.
    entries=[(s,x) for s,field in [(-1,'preTokenBalances'),(1,'postTokenBalances')] for x in (meta.get(field) or [])]
    owners={x['accountIndex']:x.get('owner') for _,x in entries if x.get('owner')}
    for sign,x in entries:
        if (x.get('owner') or owners.get(x['accountIndex']))!=wallet: continue
        a=x['uiTokenAmount']; balances[x['mint']]+=sign*Decimal(a['amount']).scaleb(-int(a['decimals']))
    pre=meta.get('preBalances',[]); post=meta.get('postBalances',[])
    if i>=len(pre) or i>=len(post): return [],'missing native balances'
    native=Decimal(post[i]-pre[i]+(meta.get('fee',0) if i==0 else 0)).scaleb(-9)
    # Include wSOL, avoiding ordinary wraps where both deltas cancel.
    quotes={'SOL':native+balances.pop(WSOL,Decimal(0))}
    for mint,name in QUOTES.items():
        if mint!=WSOL: quotes[name]=balances.pop(mint,Decimal(0))
    changed=[(m,v) for m,v in balances.items() if v]
    logs=' '.join(meta.get('logMessages') or []).lower()
    swap_hint=any(s in logs for s in ('instruction: swap','instruction: buy','instruction: sell','swap event','instruction: route','instruction: sharedaccountsroute','instruction: exactout','instruction: exactin'))
    # Opposite deltas + a swap-like instruction avoids treating ordinary SOL-funded ATA creation as a buy.
    trades=[]
    for m,v in changed:
        candidates=[(q,abs(d)) for q,d in quotes.items() if d*v<0]
        if not swap_hint or not candidates: continue
        q,amount=next(((q,a) for q,a in candidates if q!='SOL'),candidates[0])
        # Ambiguous multi-token transaction: do not attribute entire quote to each leg.
        if sum(1 for _,x in changed if x*v>0)>1: amount=None
        trades.append((m,'BUY' if v>0 else 'SELL',str(abs(v)),q,str(amount) if amount is not None else ''))
    return trades,('net swap inference' if trades else 'no supported quote swap detected; inspect signature')

def process(row):
    sig=row['sig']; wallet=row['wallet']
    try:
        t=rpc('getTransaction',[sig,{'encoding':'jsonParsed','commitment':'confirmed','maxSupportedTransactionVersion':0}])
        if t is None: raise RuntimeError('transaction not available yet')
        trades,reason=classify(t,wallet); ts=t.get('blockTime') or row['blocktime'] or row['seen']
        with db() as c:
            for m,side,amt,q,spent in trades: c.execute('INSERT OR IGNORE INTO trades(wallet,sig,mint,side,amount,quote,spent,ts) VALUES(?,?,?,?,?,?,?,?)',(wallet,sig,m,side,amt,q,spent,ts))
            c.execute("UPDATE tx SET state='done',reason=?,blocktime=COALESCE(blocktime,?) WHERE wallet=? AND sig=?",(reason,t.get('blockTime'),wallet,sig))
    except Exception as e:
        delay=min(300,2**min(8,row['attempts']+1))
        with db() as c: c.execute('UPDATE tx SET attempts=attempts+1,next_try=?,reason=? WHERE wallet=? AND sig=?',(time.time()+delay,str(e)[:300],wallet,sig))

def worker_loop():
    with ThreadPoolExecutor(max_workers=4) as pool:
        while not STOP.is_set():
            with db() as c: rows=c.execute("SELECT * FROM tx WHERE state='pending' AND next_try<=? ORDER BY seen LIMIT 100",(time.time(),)).fetchall()
            if rows: list(pool.map(process,rows))
            else: STOP.wait(.5)

MASCOTS={'BUY':'😼 ฅ(≧▽≦)ฅ  CHIBI BUY','SELL':'🙀 (╥﹏╥)  BAG EXIT'}
def telegram(message):
    if not TOKEN or not CHAT: return False
    try:
        r=requests.post(f'https://api.telegram.org/bot{TOKEN}/sendMessage',json={'chat_id':CHAT,'text':message,'link_preview_options':{'is_disabled':True}},timeout=10)
        if not r.ok or not r.json().get('ok'): return False
        return True
    except requests.RequestException: return False

def log_alert(kind,detail,ok):
    with db() as c: c.execute('INSERT INTO alerts(ts,kind,detail,ok) VALUES(?,?,?,?)',(time.time(),kind,detail,int(ok)))

def notify_loop():
    if TOKEN and CHAT:
        ok=telegram('🐱 Bubble tracker started!\nWallets: '+', '.join(active_wallets())+'\nBackup scan: '+str(INTERVAL)+' seconds.'); log_alert('startup','Telegram startup check',ok)
    while not STOP.wait(3):
        if not TOKEN or not CHAT: continue
        with db() as c: rows=c.execute('SELECT * FROM trades WHERE notified=0 ORDER BY ts LIMIT 500').fetchall()
        groups=defaultdict(list)
        for row in rows: groups[(row['wallet'],row['mint'],row['side'],row['quote'])].append(row)
        for (wallet,mint,side,quote),rs in groups.items():
            if STOP.is_set(): break
            total=sum((Decimal(r['spent']) for r in rs if r['spent']),Decimal(0)); complete=all(r['spent'] for r in rs)
            title=MASCOTS[side] if len(rs)==1 else ('⚡ ฅ(🔥ω🔥)ฅ  CHIBI FRENZY' if side=='BUY' else '🙀 CHIBI EXIT WAVE')
            message=f'{title}\nWallet: {wallet[:7]}…{wallet[-5:]}\n{side} • {len(rs)} transaction(s)\nNet quote estimate: {total:f} {quote}'+(' (partial)' if not complete else '')+f'\nMint: {mint}\nhttps://solscan.io/tx/{rs[-1]["sig"]}\nhttps://pump.fun/coin/{mint}'
            ok=telegram(message); log_alert('trade',f'{side} {len(rs)} {mint}',ok)
            if ok:
                with db() as c: c.executemany('UPDATE trades SET notified=1 WHERE wallet=? AND sig=? AND mint=? AND side=?',[(wallet,r['sig'],mint,side) for r in rs])
            else: STOP.wait(5); break
        for wallet in active_wallets():
            with db() as c: last=c.execute('SELECT MAX(finished) FROM scans WHERE ok=1 AND wallet=?',(wallet,)).fetchone()[0]
            stale=time.time()-(last or START)>30; previous=get('stale_alert',wallet=wallet)=='1'
            if stale!=previous:
                ok=telegram(('⚠️ No successful scan for 30+ seconds: ' if stale else '✅ Backup scan recovered: ')+wallet); log_alert('health',wallet+(' stale' if stale else ' recovered'),ok)
                if ok: put('stale_alert',int(stale),wallet)

def health():
    with db() as c: rows=c.execute('SELECT w.address,MAX(s.finished) FROM wallets w LEFT JOIN scans s ON w.address=s.wallet AND s.ok=1 WHERE w.active=1 GROUP BY w.address').fetchall()
    healthy=bool(rows) and all(r[1] is not None and time.time()-r[1]<max(30,INTERVAL*3) for r in rows)
    return {'ok':healthy,'active_wallets':len(rows),'healthy_wallets':sum(r[1] is not None and time.time()-r[1]<max(30,INTERVAL*3) for r in rows)},200 if healthy else 503

def status():
    with db() as c:
        scans=[dict(r) for r in c.execute('SELECT * FROM scans ORDER BY id DESC LIMIT 60')]
        trades=[dict(r) for r in c.execute('SELECT * FROM trades ORDER BY ts DESC,rowid DESC LIMIT 100')]
        tx=[dict(r) for r in c.execute('SELECT wallet,sig,state,reason,attempts,seen FROM tx ORDER BY seen DESC LIMIT 30')]
        stats=dict(c.execute('SELECT COUNT(*) scans,COALESCE(SUM(ok),0) success,MAX(CASE WHEN ok=1 THEN finished END) last_success FROM scans').fetchone())
        stats.update(dict(c.execute("SELECT COUNT(*) signatures,COALESCE(SUM(state='pending'),0) pending FROM tx").fetchone()))
        stats.update(dict(c.execute("SELECT COUNT(*) trades,COALESCE(SUM(side='BUY'),0) buys,COALESCE(SUM(notified=0),0) unnotified FROM trades").fetchone()))
        alerts=[dict(r) for r in c.execute('SELECT * FROM alerts ORDER BY id DESC LIMIT 10')]
        wallets=[]
        for w in c.execute('SELECT * FROM wallets ORDER BY rowid').fetchall():
            d=dict(w); address=d['address']
            d.update(dict(c.execute('SELECT COUNT(*) scans,COALESCE(SUM(ok),0) success,MAX(CASE WHEN ok=1 THEN finished END) last_success FROM scans WHERE wallet=?',(address,)).fetchone()))
            d['buys']=c.execute("SELECT COUNT(*) FROM trades WHERE wallet=? AND side='BUY'",(address,)).fetchone()[0]
            d['ws']=get('ws','connecting',address); wallets.append(d)
        for t in trades:
            t['match']=bool(t['side']=='BUY' and c.execute("SELECT 1 FROM trades WHERE mint=? AND side='BUY' AND wallet<>? AND ts BETWEEN ? AND ? LIMIT 1",(t['mint'],t['wallet'],t['ts']-60,t['ts']+60)).fetchone())
    return dict(wallet=WALLET,wallets=wallets,interval=INTERVAL,uptime=time.time()-START,server_time=time.time(),ws='per wallet',telegram=bool(TOKEN and CHAT),stats=stats,scans=scans,trades=trades,transactions=tx,alerts=alerts,editable=bool(PASSWORD))

class Handler(BaseHTTPRequestHandler):
    def respond(self,code,body,mime='application/json',extra=None):
        if isinstance(body,dict): body=json.dumps(body).encode()
        elif isinstance(body,str): body=body.encode()
        self.send_response(code); self.send_header('Content-Type',mime); self.send_header('Cache-Control','no-store'); self.send_header('Content-Length',str(len(body)))
        for k,v in (extra or {}).items(): self.send_header(k,v)
        self.end_headers(); self.wfile.write(body)
    def authorized(self):
        if not PASSWORD: return True
        try:
            raw=self.headers.get('Authorization',''); decoded=base64.b64decode(raw.split(' ',1)[1]).decode(); return raw.startswith('Basic ') and hmac.compare_digest(decoded.split(':',1)[1].encode(),PASSWORD.encode())
        except Exception: return False
    def deny(self): return self.respond(401,'Login required','text/plain',{'WWW-Authenticate':'Basic realm="Bubble"'})
    def do_POST(self):
        if not PASSWORD: return self.respond(403,{'error':'Set DASHBOARD_PASSWORD first'})
        if not self.authorized(): return self.deny()
        if self.path!='/api/wallets': return self.respond(404,{'error':'not found'})
        if self.headers.get('X-Bubble-Action')!='wallet' or self.headers.get('Content-Type','').split(';')[0]!='application/json': return self.respond(403,{'error':'Invalid request'})
        try:
            n=int(self.headers.get('Content-Length','0'))
            if not 0<n<=2048: raise ValueError('Invalid request size')
            payload=json.loads(self.rfile.read(n)); w=payload['address']; enabled=payload['enabled']
            if type(enabled) is not bool: raise ValueError('Invalid action')
            change_wallet(w,enabled)
            return self.respond(200,{'ok':True})
        except (ValueError,KeyError,TypeError) as e: return self.respond(400,{'error':str(e)})
    def do_GET(self):
        path=self.path.split('?',1)[0]
        if path=='/health':
            data,code=health(); return self.respond(code,data)
        if not self.authorized(): return self.deny()
        if path=='/api/status': return self.respond(200,status())
        if path=='/': return self.respond(200,Path(__file__).with_name('dashboard.html').read_bytes(),'text/html; charset=utf-8')
        return self.respond(404,{'error':'not found'})
    def log_message(self,*args): pass

if __name__=='__main__':
    init()
    if not PASSWORD: logging.warning('Dashboard password unset; do not expose publicly until configured')
    for fn in (supervisor,worker_loop,notify_loop): threading.Thread(target=fn,daemon=True).start()
    ThreadingHTTPServer(('0.0.0.0',int(os.getenv('PORT','8080'))),Handler).serve_forever()
