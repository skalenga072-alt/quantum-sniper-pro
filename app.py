"""Single-process authenticated mobile PAPER trading service."""
import asyncio, base64, hmac, json, os, random, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit
from datetime import datetime
from engine import Engine
ROOT=Path(__file__).resolve().parent
MAX_AGE=5

import inspect, traceback, math, re
from urllib.parse import quote
from urllib.request import Request, build_opener, HTTPRedirectHandler
from urllib.error import HTTPError

class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs): return None

def status(engine,label,source=None):
    with engine.lock:
        engine.feed=label
        if source is not None: engine.source=source
    print('MetaApi: '+label,flush=True)

def error_detail(exc):
    info=type(exc).__name__
    if isinstance(exc,HTTPError): info+=' HTTP '+str(exc.code)
    trace=' > '.join(f'{Path(f.filename).name}:{f.lineno}:{f.name}' for f in traceback.extract_tb(exc.__traceback__))
    return info+' | '+trace

def read_price(token,account_id,symbol,region):
    if not isinstance(region,str) or not re.fullmatch(r'[a-z0-9][a-z0-9-]{0,39}',region):
        raise ValueError('Invalid region')
    url=(f'https://mt-client-api-v1.{region}.agiliumtrade.ai/users/current/accounts/'
         +quote(account_id,safe='')+'/symbols/'+quote(symbol,safe='')+'/current-price')
    request=Request(url,headers={'Accept':'application/json','auth-token':token})
    with build_opener(NoRedirect()).open(request,timeout=10) as response:
        return json.loads(response.read(65536))

def ingest(engine,price,symbol,last_stamp,monitor=False):
    try:
        if price.get('symbol')!=symbol: return last_stamp,'wrong symbol'
        stamp=price.get('time')
        if isinstance(stamp,str): stamp=datetime.fromisoformat(stamp.replace('Z','+00:00'))
        if not isinstance(stamp,datetime) or stamp.tzinfo is None: return last_stamp,'invalid quote time'
        stamp=stamp.timestamp(); age=time.time()-stamp
        bid,ask=float(price['bid']),float(price['ask'])
        if not (math.isfinite(bid) and math.isfinite(ask) and 0<bid<=ask): return last_stamp,'invalid price'
        if age>MAX_AGE or age < -2: return last_stamp,'stale quote (market may be closed)'
        if last_stamp is not None and stamp<=last_stamp: return last_stamp,'no new quote'
        with engine.lock:
            if monitor and engine.mode=='running': engine.mode='paused'
            engine.tick(bid,ask,time.monotonic()-max(0,age))
            engine.feed='REST monitoring · quote received' if monitor else 'Streaming · quote received'
        return stamp,'fresh quote'
    except (ValueError,KeyError,TypeError,OverflowError,AttributeError): return last_stamp,'invalid quote'

async def rest_feed(engine,token,account_id,symbol,region):
    status(engine,'Streaming unavailable; REST monitoring only','METAAPI REST MONITOR')
    deadline=time.monotonic()+300
    last_stamp=None; last_result=None
    while time.monotonic()<deadline:
        delay=5
        try:
            price=await asyncio.to_thread(read_price,token,account_id,symbol,region)
            last_stamp,result=ingest(engine,price,symbol,last_stamp,monitor=True)
            if result!=last_result:
                status(engine,'REST reachable · '+result+' · monitoring only')
                last_result=result
        except HTTPError as exc:
            if exc.code==429:
                delay=60
                try:
                    data=json.loads(exc.read(65536))
                    retry=data.get('metadata',{}).get('recommendedRetryTime')
                    if retry:
                        interval=datetime.fromisoformat(retry.replace('Z','+00:00')).timestamp()-time.time()
                        delay=max(60,interval)
                except (ValueError,TypeError,AttributeError,OverflowError): pass
                status(engine,'REST rate limited; monitoring paused until retry')
            elif exc.code in (401,403,404):
                status(engine,'REST HTTP '+str(exc.code)+'; check account, token permissions or symbol')
                raise
            else:
                delay=30
                status(engine,'REST HTTP '+str(exc.code)+'; retrying')
        except Exception as exc:
            delay=30
            status(engine,'REST request failed: '+type(exc).__name__+'; retrying')
        # Honor the retry delay even if the streaming-retry window has elapsed.
        await asyncio.sleep(delay)

async def feed(engine,token,account_id,symbol):
    from metaapi_cloud_sdk import MetaApi, SynchronizationListener
    latest=None; ready=False; region=None; fallback=False
    class Listener(SynchronizationListener):
        async def on_symbol_price_updated(self,instance_index,price):
            nonlocal latest
            if ready:
                latest,_=ingest(engine,price,symbol,latest)
    with engine.lock:
        engine.mode='paused' if engine.positions else 'stopped'
        engine.source='METAAPI CONNECTING'
        if not engine.positions: engine.quote=None; engine.ticks.clear()
    status(engine,'SDK initialization')
    api=MetaApi(token); connection=None
    try:
        status(engine,'Account lookup')
        account=await api.metatrader_account_api.get_account(account_id)
        if account.state!='DEPLOYED':
            status(engine,'MetaApi account not deployed')
            return
        status(engine,'Waiting for broker connection')
        await account.wait_connected()
        region=account.region
        status(engine,'Creating streaming connection')
        try:
            connection=account.get_streaming_connection()
            connection.add_synchronization_listener(Listener())
            await connection.connect()
            await connection.wait_synchronized()
            await connection.subscribe_to_market_data(symbol,[{'type':'quotes'}])
            status(engine,'Streaming subscribed; waiting for fresh quotes','METAAPI PAPER')
            ready=True
            while True: await asyncio.sleep(1)
        except Exception as exc:
            ready=False
            with engine.lock:
                engine.mode='paused'
                engine.source='METAAPI CONNECTING'
            status(engine,'Streaming failed: '+error_detail(exc))
            fallback=True
    finally:
        if connection:
            try: await connection.close()
            except Exception as exc: print('MetaApi cleanup: '+error_detail(exc),flush=True)
        try:
            result=api.close()
            if inspect.isawaitable(result): await result
        except Exception as exc: print('MetaApi SDK cleanup: '+error_detail(exc),flush=True)
    if fallback:
        await rest_feed(engine,token,account_id,symbol,region)

def live_worker(engine,token,account_id,symbol):
    while True:
        try: asyncio.run(feed(engine,token,account_id,symbol))
        except Exception as exc:
            with engine.lock:
                engine.mode='paused'
                engine.source='METAAPI CONNECTING'
                engine.feed='Connection interrupted ('+type(exc).__name__+'); retrying'
                engine.event('Feed interruption; new entries paused.')
            print('MetaApi connection: '+error_detail(exc),flush=True)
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
                if self.path=='/command':
                    with engine.lock:
                        if obj['action']=='start' and engine.source not in ('SYNTHETIC','METAAPI PAPER'):
                            raise ValueError('Start unavailable until streaming is ready; REST is monitoring only')
                        engine.command(obj['action'])
                elif self.path=='/settings': engine.configure(obj)
                else: self.send(404,{'error':'Not found'}); return
                self.send(200,engine.state())
            except (ValueError,KeyError,TypeError) as exc: self.send(400,{'error':str(exc)})
    server=ThreadingHTTPServer(('0.0.0.0',int(os.environ.get('PORT','10000'))),Handler)
    print('Quantum Sniper Pro: paper service started',flush=True)
    server.serve_forever()
if __name__=='__main__': main()
