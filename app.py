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
        c.executescript('''PRAGMA journal_mode=WAL;
        CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY,v TEXT);
        CREATE TABLE IF NOT EXISTS tx(sig TEXT PRIMARY KEY, slot INTEGER, blocktime INTEGER, state TEXT DEFAULT 'pending', attempts INTEGER DEFAULT 0, next_try REAL DEFAULT 0, reason TEXT DEFAULT '', seen REAL);
        CREATE TABLE IF NOT EXISTS trades(sig TEXT,mint TEXT,side TEXT,amount TEXT,quote TEXT,spent TEXT,ts REAL,notified INTEGER DEFAULT 0,PRIMARY KEY(sig,mint,side));
        CREATE TABLE IF NOT EXISTS scans(id INTEGER PRIMARY KEY,started REAL,finished REAL,ok INTEGER,found INTEGER,detail TEXT);
        CREATE TABLE IF NOT EXISTS alerts(id INTEGER PRIMARY KEY,ts REAL,kind TEXT,detail TEXT,ok INTEGER);
        ''')
        old=c.execute("SELECT v FROM kv WHERE k='wallet'").fetchone()
        if old and old[0]!=WALLET: raise RuntimeError('Use a fresh DATA_DIR for a different wallet')
        c.execute("INSERT OR IGNORE INTO kv VALUES('wallet',?)",(WALLET,))

def get(k,default=''):
    with db() as c:
        row=c.execute('SELECT v FROM kv WHERE k=?',(k,)).fetchone(); return row[0] if row else default

def put(k,v):
    with db() as c: c.execute('INSERT INTO kv VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v',(k,str(v)))

def rpc(method,params):
    r=requests.post(RPC,json={'jsonrpc':'2.0','id':1,'method':method,'params':params},timeout=12); r.raise_for_status(); j=r.json()
    if 'error' in j: raise RuntimeError(str(j['error']))
    return j['result']

def enqueue(c,sig,slot=None,bt=None):
    return c.execute('INSERT OR IGNORE INTO tx(sig,slot,blocktime,seen) VALUES(?,?,?,?)',(sig,slot,bt,time.time())).rowcount

def scan_once():
    started=time.time(); found=0; ok=0; detail=''
    try:
        cursor=get('cursor'); initialized=get('initialized')=='1'; before=None; head=None; anchor=not cursor; pages=0
        while True:
            cfg={'commitment':'confirmed','limit':1000 if initialized else 1}
            if before: cfg['before']=before
            rows=rpc('getSignaturesForAddress',[WALLET,cfg]); pages+=1
            if head is None and rows: head=rows[0]['signature']
            if not initialized:
                # First start establishes a baseline; subsequent starts use the saved cursor.
                with db() as c:
                    c.execute("INSERT OR REPLACE INTO kv VALUES('cursor',?)",(head or '',)); c.execute("INSERT OR REPLACE INTO kv VALUES('initialized','1')")
                detail='Initial baseline established'; break
            with db() as c:
                for row in rows:
                    if row['signature']==cursor: anchor=True; break
                    found+=enqueue(c,row['signature'],row.get('slot'),row.get('blockTime'))
            if cursor and anchor: break
            if len(rows)<cfg['limit']: break
            before=rows[-1]['signature']
            if pages>=100: raise RuntimeError('Backfill exceeded 100 pages; cursor not advanced')
        if initialized:
            if cursor and not anchor: raise RuntimeError('Previous cursor absent from RPC history; possible gap; cursor not advanced')
            if head: put('cursor',head)
            detail=f'{pages} page(s); new signatures: {found}'
        ok=1
    except Exception as e: detail=str(e)[:350]; logging.warning('Scan: %s',detail)
    finally:
        with db() as c: c.execute('INSERT INTO scans(started,finished,ok,found,detail) VALUES(?,?,?,?,?)',(started,time.time(),ok,found,detail))
    return ok

def poll_loop():
    deadline=time.monotonic()
    while not STOP.is_set():
        scan_once(); deadline+=INTERVAL
        if deadline<time.monotonic(): deadline=time.monotonic()
        STOP.wait(max(0,deadline-time.monotonic()))

def ws_loop():
    while not STOP.is_set():
        try:
            def on_open(w):
                w.send(json.dumps({'jsonrpc':'2.0','id':1,'method':'logsSubscribe','params':[{'mentions':[WALLET]},{'commitment':'confirmed'}]}))
            def on_message(w,msg):
                j=json.loads(msg)
                if j.get('id')==1:
                    if 'error' in j: w.close(); return
                    put('ws','connected'); return
                if j.get('method')=='logsNotification':
                    result=j['params']['result']; value=result['value']
                    with db() as c: enqueue(c,value['signature'],result['context']['slot'])
                    put('last_ws_event',time.time())
            def on_close(*args): put('ws','disconnected')
            def on_error(w,e): put('ws','disconnected'); logging.warning('WebSocket: %s',e)
            websocket.WebSocketApp(WS,on_open=on_open,on_message=on_message,on_close=on_close,on_error=on_error).run_forever(ping_interval=20,ping_timeout=8)
        except Exception as e: logging.warning('WebSocket: %s',e)
        put('ws','disconnected'); STOP.wait(3)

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
    sig=row['sig']
    try:
        t=rpc('getTransaction',[sig,{'encoding':'jsonParsed','commitment':'confirmed','maxSupportedTransactionVersion':0}])
        if t is None: raise RuntimeError('transaction not available yet')
        trades,reason=classify(t); ts=t.get('blockTime') or row['blocktime'] or row['seen']
        with db() as c:
            for m,side,amt,q,spent in trades: c.execute('INSERT OR IGNORE INTO trades(sig,mint,side,amount,quote,spent,ts) VALUES(?,?,?,?,?,?,?)',(sig,m,side,amt,q,spent,ts))
            c.execute("UPDATE tx SET state='done',reason=?,blocktime=COALESCE(blocktime,?) WHERE sig=?",(reason,t.get('blockTime'),sig))
    except Exception as e:
        delay=min(300,2**min(8,row['attempts']+1))
        with db() as c: c.execute('UPDATE tx SET attempts=attempts+1,next_try=?,reason=? WHERE sig=?',(time.time()+delay,str(e)[:300],sig))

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
        ok=telegram('🐱 Bubble tracker started!\nWallet: '+WALLET+'\nBackup scan: '+str(INTERVAL)+' seconds.'); log_alert('startup','Telegram startup check',ok)
    while not STOP.wait(3):
        if not TOKEN or not CHAT: continue
        with db() as c: rows=c.execute('SELECT * FROM trades WHERE notified=0 ORDER BY ts LIMIT 500').fetchall()
        groups=defaultdict(list)
        for row in rows: groups[(row['mint'],row['side'],row['quote'])].append(row)
        for (mint,side,quote),rs in groups.items():
            if STOP.is_set(): break
            total=sum((Decimal(r['spent']) for r in rs if r['spent']),Decimal(0)); complete=all(r['spent'] for r in rs)
            title=MASCOTS[side] if len(rs)==1 else ('⚡ ฅ(🔥ω🔥)ฅ  CHIBI FRENZY' if side=='BUY' else '🙀 CHIBI EXIT WAVE')
            message=f'{title}\n{side} • {len(rs)} transaction(s)\nNet quote estimate: {total:f} {quote}'+(' (partial)' if not complete else '')+f'\nMint: {mint}\nhttps://solscan.io/tx/{rs[-1]["sig"]}\nhttps://pump.fun/coin/{mint}'
            ok=telegram(message); log_alert('trade',f'{side} {len(rs)} {mint}',ok)
            if ok:
                with db() as c: c.executemany('UPDATE trades SET notified=1 WHERE sig=? AND mint=? AND side=?',[(r['sig'],mint,side) for r in rs])
            else: STOP.wait(5); break
        # Self-monitoring: independent external uptime monitoring is still required for server outages.
        with db() as c: last=c.execute('SELECT MAX(finished) FROM scans WHERE ok=1').fetchone()[0]
        stale=time.time()-(last or START)>30; previous=get('stale_alert')=='1'
        if stale!=previous:
            ok=telegram('⚠️ Bubble: no successful backup scan for 30+ seconds' if stale else '✅ Bubble: backup scan recovered'); log_alert('health','stale' if stale else 'recovered',ok)
            if ok: put('stale_alert',int(stale))

def health():
    with db() as c: last=c.execute('SELECT MAX(finished) FROM scans WHERE ok=1').fetchone()[0]
    healthy=last is not None and time.time()-last<max(30,INTERVAL*3)
    return {'ok':healthy,'last_success':last},200 if healthy else 503

def status():
    with db() as c:
        scans=[dict(r) for r in c.execute('SELECT * FROM scans ORDER BY id DESC LIMIT 30')]
        trades=[dict(r) for r in c.execute('SELECT * FROM trades ORDER BY ts DESC,rowid DESC LIMIT 100')]
        tx=[dict(r) for r in c.execute('SELECT sig,state,reason,attempts,seen FROM tx ORDER BY seen DESC LIMIT 30')]
        stats=dict(c.execute('SELECT COUNT(*) scans, COALESCE(SUM(ok),0) success,MAX(CASE WHEN ok=1 THEN finished END) last_success FROM scans').fetchone())
        stats.update(dict(c.execute("SELECT COUNT(*) signatures,COALESCE(SUM(state='pending'),0) pending FROM tx").fetchone()))
        stats.update(dict(c.execute("SELECT COUNT(*) trades,COALESCE(SUM(side='BUY'),0) buys,COALESCE(SUM(notified=0),0) unnotified FROM trades").fetchone()))
        alerts=[dict(r) for r in c.execute('SELECT * FROM alerts ORDER BY id DESC LIMIT 10')]
    return dict(wallet=WALLET,interval=INTERVAL,uptime=time.time()-START,server_time=time.time(),ws=get('ws','connecting'),telegram=bool(TOKEN and CHAT),stats=stats,scans=scans,trades=trades,transactions=tx,alerts=alerts)

class Handler(BaseHTTPRequestHandler):
    def respond(self,code,body,mime='application/json',extra=None):
        if isinstance(body,dict): body=json.dumps(body).encode()
        elif isinstance(body,str): body=body.encode()
        self.send_response(code); self.send_header('Content-Type',mime); self.send_header('Cache-Control','no-store'); self.send_header('Content-Length',str(len(body)))
        for k,v in (extra or {}).items(): self.send_header(k,v)
        self.end_headers(); self.wfile.write(body)
    def do_GET(self):
        path=self.path.split('?',1)[0]
        if path=='/health':
            data,code=health(); return self.respond(code,data)
        if PASSWORD:
            try:
                raw=self.headers.get('Authorization',''); decoded=base64.b64decode(raw.split(' ',1)[1]).decode(); valid=raw.startswith('Basic ') and hmac.compare_digest(decoded.split(':',1)[1].encode(),PASSWORD.encode())
            except Exception: valid=False
            if not valid: return self.respond(401,'Login required','text/plain',{'WWW-Authenticate':'Basic realm="Bubble"'})
        if path=='/api/status': return self.respond(200,status())
        if path=='/': return self.respond(200,Path(__file__).with_name('dashboard.html').read_bytes(),'text/html; charset=utf-8')
        return self.respond(404,{'error':'not found'})
    def log_message(self,*args): pass

if __name__=='__main__':
    init(); put('ws','connecting')
    if not PASSWORD: logging.warning('Dashboard password unset; do not expose publicly until configured')
    for fn in (poll_loop,ws_loop,worker_loop,notify_loop): threading.Thread(target=fn,daemon=True).start()
    ThreadingHTTPServer(('0.0.0.0',int(os.getenv('PORT','8080'))),Handler).serve_forever()
