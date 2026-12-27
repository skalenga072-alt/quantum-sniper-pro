"""Single-process authenticated mobile PAPER trading service."""
import asyncio, base64, hmac, json, os, random, threading, time, inspect, traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit
from datetime import datetime
from engine import Engine
ROOT=Path(__file__).resolve().parent
MAX_AGE=5

# Diagnostics never include tokens, account details, exception values, or HTTP bodies.
SAFE_KEYS = frozenset(('region','regions','id','_id','state','connectionStatus','accountId',
    'type','name','symbol','bid','ask','time','brokerTime','accessToken','accessRules',
    'applications','roles','resources','domain','hostname','url','token','instances',
    'instanceIndex','replicas','accountReplicas','version','status','code','message',
    'login','server','platform','reliability','magic','metastatsApiEnabled'))

def diagnostic(exc):
    detail=type(exc).__name__
    if isinstance(exc,KeyError) and exc.args:
        key=exc.args[0]
        detail+='; missing field: '+(key if isinstance(key,str) and key in SAFE_KEYS else '[unlisted field]')
    if isinstance(exc,ModuleNotFoundError) and exc.name and all(c.isalnum() or c in '._' for c in exc.name):
        detail+=': '+exc.name
    trace=' > '.join(f'{Path(f.filename).name}:{f.lineno}:{f.name}' for f in traceback.extract_tb(exc.__traceback__))
    return detail,trace

def stage(engine, label):
    with engine.lock: engine.connection_stage=label
    print('MetaApi stage: '+label,flush=True)

async def feed(engine, token, account_id, symbol):
    stage(engine,'SDK import')
    from metaapi_cloud_sdk import MetaApi, SynchronizationListener
    class Listener(SynchronizationListener):
        async def on_symbol_price_updated(self, instance_index, price):
            if price.get('symbol')!=symbol: return
            stamp=price.get('time')
            try:
                if isinstance(stamp,str): stamp=datetime.fromisoformat(stamp.replace('Z','+00:00'))
                if not isinstance(stamp,datetime) or abs(time.time()-stamp.timestamp())>MAX_AGE: return
                engine.tick(float(price['bid']),float(price['ask']))
            except (ValueError,KeyError,TypeError): return
    stage(engine,'SDK initialization')
    api=MetaApi(token); connection=None
    try:
        stage(engine,'Account lookup')
        account=await api.metatrader_account_api.get_account(account_id)
        stage(engine,'Account state check')
        if account.state!='DEPLOYED':
            with engine.lock: engine.feed='MetaApi account not deployed; deploy it in MetaApi dashboard'
            await asyncio.sleep(25)
            return
        with engine.lock: engine.feed='Waiting for MetaApi broker connection'
        stage(engine,'Wait for broker connection')
        await account.wait_connected()
        with engine.lock: engine.feed='Broker connected; synchronizing market data'
        stage(engine,'Create streaming connection')
        connection=account.get_streaming_connection()
        stage(engine,'Register quote listener')
        connection.add_synchronization_listener(Listener())
        stage(engine,'Streaming connect')
        await connection.connect()
        stage(engine,'Streaming synchronization')
        await connection.wait_synchronized()
        stage(engine,'Subscribe to quotes')
        await connection.subscribe_to_market_data(symbol,[{'type':'quotes'}])
        with engine.lock: engine.feed='Subscribed to '+symbol+'; waiting for fresh quotes'
        stage(engine,'Quote subscription ready')
        while True: await asyncio.sleep(1)
    finally:
        # Cleanup must not hide the initial error.
        if connection:
            try: await connection.close()
            except Exception as exc:
                detail,trace=diagnostic(exc)
                print('MetaApi cleanup (connection): '+detail+' | '+trace,flush=True)
        try:
            result=api.close()
            if inspect.isawaitable(result): await result
        except Exception as exc:
            detail,trace=diagnostic(exc)
            print('MetaApi cleanup (SDK): '+detail+' | '+trace,flush=True)

def live_worker(engine,token,account_id,symbol):
    while True:
        try: asyncio.run(feed(engine,token,account_id,symbol))
        except Exception as exc:
            with engine.lock:
                engine.mode='paused'
                detail,trace=diagnostic(exc)
                location=getattr(engine,'connection_stage','Unknown stage')
                engine.feed='Connection interrupted at '+location+' ('+detail+'); retrying'
                print('MetaApi connection: '+location+' | '+detail+' | '+trace,flush=True)
                engine.event('Feed interruption; new entries paused.')
        time.sleep(20)

def watchdog(engine):
    while True:
        time.sleep(.5)
        with engine.lock:
            if engine.mode=='running' and (not engine.quote or time.monotonic()-engine.quote['t']>MAX_AGE):
                engine.mode='paused'; engine.event('Stale quotes: auto-paused; exits await fresh prices.')

def test_feed(engine):
    rng=random.Random(814); mid=2700.; i=0
    while True:
        mid+=(.085 if (i//32)%2==0 else -.085)+rng.gauss(0,.055)
        spread=.1+rng.random()*.04; engine.tick(mid-spread/2,mid+spread/2); i+=1; time.sleep(.15)

def main():
    password=os.environ.get('APP_PASSWORD','')
    if len(password)<16: raise SystemExit('Set APP_PASSWORD (16+ characters) before starting.')
    token=os.environ.get('METAAPI_TOKEN',''); account=os.environ.get('METAAPI_ACCOUNT_ID','')
    symbol=os.environ.get('METAAPI_SYMBOL','XAUUSD')
    synthetic=os.environ.get('SYNTHETIC_TEST')=='1'
    if not synthetic and not (token and account): raise SystemExit('Set MetaApi credentials, or SYNTHETIC_TEST=1 for UI testing.')
    engine=Engine('SYNTHETIC' if synthetic else 'METAAPI PAPER'); engine.symbol=symbol
    threading.Thread(target=test_feed if synthetic else live_worker,args=(engine,) if synthetic else (engine,token,account,symbol),daemon=True).start()
    threading.Thread(target=watchdog,args=(engine,),daemon=True).start()
    expected=('Basic '+base64.b64encode(('owner:'+password).encode()).decode()).encode()
    static={'/manifest.json':('manifest.json','application/manifest+json'),'/sw.js':('sw.js','text/javascript'),'/icon-192.png':('icon-192.png','image/png'),'/icon-512.png':('icon-512.png','image/png')}
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args): pass
        def send(self,status,obj,kind='application/json',challenge=False):
            body=json.dumps(obj,allow_nan=False).encode() if kind=='application/json' else obj
            self.send_response(status); self.send_header('Content-Type',kind); self.send_header('Content-Length',str(len(body)))
            self.send_header('Cache-Control','no-store'); self.send_header('X-Content-Type-Options','nosniff'); self.send_header('X-Frame-Options','DENY')
            self.send_header('Referrer-Policy','no-referrer')
            if challenge: self.send_header('WWW-Authenticate','Basic realm="Quantum Sniper", charset="UTF-8"')
            self.end_headers(); self.wfile.write(body)
        def authorized(self):
            if hmac.compare_digest(self.headers.get('Authorization','').encode(),expected): return True
            self.send(401,{'error':'Sign in as owner.'},challenge=True); return False
        def do_GET(self):
            path=urlsplit(self.path).path
            if path=='/health': self.send(200,{'ok':True}); return
            if path in static:
                name,kind=static[path]; self.send(200,(ROOT/name).read_bytes(),kind); return
            if not self.authorized(): return
            if path=='/': self.send(200,(ROOT/'index.html').read_bytes(),'text/html; charset=utf-8')
            elif path=='/state':
                result=engine.state(); result['symbol']=symbol; self.send(200,result)
            else: self.send(404,{'error':'Not found'})
        def do_POST(self):
            if not self.authorized(): return
            # Require same-origin browser writes and JSON; no cross-origin access.
            origin=self.headers.get('Origin','')
            if not origin or urlsplit(origin).netloc!=self.headers.get('Host') or self.headers.get('Content-Type')!='application/json' or self.headers.get('Sec-Fetch-Site') not in (None,'same-origin'):
                self.send(403,{'error':'Same-origin JSON required'}); return
            try:
                n=int(self.headers.get('Content-Length','0'))
                if not 0<n<=4096: raise ValueError('Invalid request length')
                obj=json.loads(self.rfile.read(n))
                if self.path=='/command': engine.command(obj['action'])
                elif self.path=='/settings': engine.configure(obj)
                else: self.send(404,{'error':'Not found'}); return
                self.send(200,engine.state())
            except (ValueError,KeyError,TypeError) as exc: self.send(400,{'error':str(exc)})
    server=ThreadingHTTPServer(('0.0.0.0',int(os.environ.get('PORT','10000'))),Handler)
    print('Quantum Sniper Pro: paper service started',flush=True)
    server.serve_forever()
if __name__=='__main__': main()
