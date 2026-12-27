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

def read_endpoint(token,account_id,region,tail):
    if not isinstance(region,str) or not re.fullmatch(r'[a-z0-9][a-z0-9-]{0,39}',region):
        raise ValueError('Invalid region')
    url=(f'https://mt-client-api-v1.{region}.agiliumtrade.ai/users/current/accounts/'
         +quote(account_id,safe='')+tail)
    request=Request(url,headers={'Accept':'application/json','auth-token':token})
    with build_opener(NoRedirect()).open(request,timeout=10) as response:
        return json.loads(response.read(1048576))

def read_market(token,account_id,region,tail):
    return read_endpoint(token,account_id,region,'/symbols'+tail)

def read_price(token,account_id,symbol,region):
    return read_market(token,account_id,region,'/'+quote(symbol,safe='')+'/current-price')

def read_symbols(token,account_id,region):
    data=read_market(token,account_id,region,'')
    if not isinstance(data,list): raise ValueError('Invalid broker symbol directory')
    return sorted(set(x for x in data if isinstance(x,str) and 0<len(x)<=80 and x.isprintable()))[:10000]

def active(engine,symbol,revision):
    with engine.lock: return engine.symbol==symbol and engine.revision==revision

def select_symbol(engine,symbol):
    with engine.lock:
        if engine.mode=='running' or engine.positions or engine.emergency:
            raise ValueError('Stop the engine and close paper positions before switching.')
        if symbol not in engine.broker_symbols:
            raise ValueError('Symbol is not confirmed by your broker.')
        if symbol==engine.symbol: return
        engine.revision+=1
        engine.symbol=symbol
        engine.quote=None; engine.ticks.clear()
        engine.mode='stopped'; engine.source='METAAPI CONNECTING'
        engine.feed='Switching to '+symbol; engine.signal='WAIT'
        engine.score=0.; engine.edge=0.; engine.reason='Waiting for selected instrument'
        engine.preflight=None; engine.preflight_status='Refresh broker details for selected symbol'
        engine.event('Selected '+symbol+'; paper statistics remain for gold only.')

def safe_number(value):
    return value if isinstance(value,(int,float)) and not isinstance(value,bool) and math.isfinite(value) else None

def read_preflight(token,account_id,region,symbol,identity=None):
    a=read_endpoint(token,account_id,region,'/account-information')
    p=read_market(token,account_id,region,'/'+quote(symbol,safe='')+'/specification')
    if not isinstance(a,dict) or not isinstance(p,dict) or p.get('symbol')!=symbol:
        raise ValueError('Unexpected broker response')
    # Return only fields needed by the authenticated owner. No login or personal name.
    info={k:safe_number(a.get(k)) for k in ('balance','equity','margin','freeMargin','leverage')}
    info['currency']=a.get('currency') if a.get('currency') in ('GBP','USD','EUR','AUD','CAD','CHF','JPY','NZD','SGD','HKD','ZAR') else None
    info['tradeAllowed']=a.get('tradeAllowed') is True
    info['investorMode']=a.get('investorMode') if isinstance(a.get('investorMode'),bool) else None
    info['server']=str(a.get('server') or (identity or {}).get('server') or '')[:120]
    info['login_suffix']=(identity or {}).get('login_suffix')
    info['region']=region
    info['type']=a.get('type') if a.get('type') in ('ACCOUNT_TRADE_MODE_REAL','ACCOUNT_TRADE_MODE_DEMO','ACCOUNT_TRADE_MODE_CONTEST') else None
    spec={k:safe_number(p.get(k)) for k in ('minVolume','maxVolume','volumeStep','contractSize','tickSize')}
    spec['symbol']=symbol
    # Optional real open-position summary; never confuse it with paper positions.
    positions=None
    try:
        rows=read_endpoint(token,account_id,region,'/positions')
        if isinstance(rows,list):
            positions=[]
            for row in rows:
                if not isinstance(row,dict): continue
                positions.append({'symbol':str(row.get('symbol',''))[:80],
                    'side':{'POSITION_TYPE_BUY':'BUY','POSITION_TYPE_SELL':'SELL'}.get(row.get('type'),'—'),
                    'volume':safe_number(row.get('volume')),'price':safe_number(row.get('openPrice')),
                    'profit':safe_number(row.get('profit'))})
    except Exception: pass
    return {'account':info,'spec':spec,'positions':positions,'checked_at':time.time()}

def schedule_preflight(engine,token,account_id):
    with engine.lock:
        if engine.preflight_busy: raise ValueError('Broker check already in progress')
        if not engine.region: raise ValueError('Wait for broker account lookup')
        region,symbol,revision=engine.region,engine.symbol,engine.revision
        identity=engine.account_identity.copy()
        engine.preflight_busy=True
        engine.last_account_check=time.monotonic()
        engine.preflight_status='Reading broker account and symbol details'
    def run():
        try:
            data=read_preflight(token,account_id,region,symbol,identity)
            with engine.lock:
                if engine.symbol==symbol and engine.revision==revision:
                    engine.preflight=data
                    a=data['account']
                    if a['balance'] is None or a['equity'] is None or a['freeMargin'] is None:
                        engine.preflight_status='Broker returned incomplete funds data; verify MT5 account'
                    elif a['balance']<=0 or a['equity']<=0 or a['freeMargin']<=0:
                        engine.preflight_status='Broker reports zero or negative available funds; verify the MT5 login and balance'
                    elif a['investorMode'] or not a['tradeAllowed']:
                        engine.preflight_status='Broker trade permission not confirmed; verify account access'
                    else:
                        engine.preflight_status='Broker funds received; live execution is not implemented'
                    if not engine.plan_currency or engine.plan_currency!=data['account']['currency']:
                        engine.plan_currency=data['account']['currency']
                        engine.live_plan={'lot':.01,'loss_limit':20 if engine.plan_currency=='GBP' else None,'max_positions':1}
        except Exception as exc:
            with engine.lock:
                if engine.revision==revision:
                    engine.preflight=None
                    engine.preflight_status='Read-only check failed: '+type(exc).__name__+((' HTTP '+str(exc.code)) if isinstance(exc,HTTPError) else '')
        finally:
            with engine.lock: engine.preflight_busy=False
    threading.Thread(target=run,daemon=True).start()

def set_trading_mode(engine,mode):
    if mode not in ('paper','live_setup'): raise ValueError('Unknown mode')
    with engine.lock:
        if engine.mode=='running' or engine.positions or engine.emergency:
            raise ValueError('Stop and close paper positions before switching modes')
        engine.trading_mode=mode
        engine.mode='stopped'
        engine.event('Paper mode selected' if mode=='paper' else 'Live setup selected; real order execution locked')

def save_live_plan(engine,data):
    with engine.lock:
        if engine.trading_mode!='live_setup': raise ValueError('Select Live setup first')
        if not engine.preflight or engine.preflight['spec']['symbol']!=engine.symbol or time.time()-engine.preflight['checked_at']>300:
            raise ValueError('Refresh broker details first')
        spec=engine.preflight['spec']; info=engine.preflight['account']
        lot=safe_number(data.get('lot')); cap=safe_number(data.get('loss_limit')); count=safe_number(data.get('max_positions'))
        if lot is None or cap is None or count is None or not (0<cap<=info.get('equity',0) if info.get('equity') is not None else False) or not 1<=count<=8 or count!=int(count):
            raise ValueError('Enter a positive loss limit within equity and 1–8 positions')
        lo,hi,step=(spec.get(k) for k in ('minVolume','maxVolume','volumeStep'))
        if None in (lo,hi,step) or step<=0 or not lo<=lot<=hi or abs((lot-lo)/step-round((lot-lo)/step))>1e-6:
            raise ValueError('Lot size does not match broker volume limits or increments')
        if not info.get('currency'): raise ValueError('Account currency unavailable')
        engine.live_plan={'lot':lot,'loss_limit':cap,'max_positions':int(count)}
        engine.plan_currency=info['currency']
        engine.event('Live test plan saved for review; no real orders enabled')

def state_snapshot(engine):
    with engine.lock:
        result=engine.state()
        result['broker_symbols']=engine.broker_symbols
        result['catalog_status']=engine.catalog_status
        result['paper_symbol']=engine.paper_symbol
        result.update(trading_mode=engine.trading_mode,preflight=engine.preflight if engine.preflight and engine.preflight['spec']['symbol']==engine.symbol else None,preflight_status=engine.preflight_status,preflight_busy=engine.preflight_busy,live_plan=engine.live_plan,plan_currency=engine.plan_currency,live_execution_enabled=False)
        return result

def ingest(engine,price,symbol,last_stamp,monitor=False,revision=None):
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
            if symbol!=engine.symbol or (revision is not None and revision!=engine.revision): return last_stamp,'selection changed'
            if monitor and engine.mode=='running': engine.mode='paused'
            engine.tick(bid,ask,time.monotonic()-max(0,age))
            engine.feed=('REST monitoring' if engine.source=='METAAPI REST MONITOR' else 'Streaming monitoring' if monitor else 'Streaming')+' · quote received'
        return stamp,'fresh quote'
    except (ValueError,KeyError,TypeError,OverflowError,AttributeError): return last_stamp,'invalid quote'

async def rest_feed(engine,token,account_id,symbol,region,revision):
    if not active(engine,symbol,revision): return
    status(engine,'Streaming unavailable; REST monitoring only','METAAPI REST MONITOR')
    deadline=time.monotonic()+300
    last_stamp=None; last_result=None
    while time.monotonic()<deadline and active(engine,symbol,revision):
        delay=5
        try:
            price=await asyncio.to_thread(read_price,token,account_id,symbol,region)
            if not active(engine,symbol,revision): return
            last_stamp,result=ingest(engine,price,symbol,last_stamp,monitor=True,revision=revision)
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
        if delay>=60:
            await asyncio.sleep(delay) # rate-limit delay applies across switches
        else:
            for _ in range(int(delay*2)):
                if not active(engine,symbol,revision): return
                await asyncio.sleep(.5)

async def feed(engine,token,account_id,symbol,revision):
    from metaapi_cloud_sdk import MetaApi, SynchronizationListener
    latest=None; ready=False; region=None; fallback=False
    class Listener(SynchronizationListener):
        async def on_symbol_price_updated(self,instance_index,price):
            nonlocal latest
            if ready and active(engine,symbol,revision):
                latest,_=ingest(engine,price,symbol,latest,monitor=symbol!=engine.paper_symbol,revision=revision)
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
        with engine.lock:
            engine.region=region
            login=str(getattr(account,'login','') or '')
            engine.account_identity={'login_suffix':login[-4:] if login.isdigit() else None,'server':str(getattr(account,'server','') or '')[:120]}
        try:
            if time.monotonic()-engine.catalog_updated>300 or not engine.broker_symbols:
                directory=await asyncio.to_thread(read_symbols,token,account_id,region)
                with engine.lock:
                    engine.broker_symbols=directory; engine.catalog_status='Broker directory loaded'; engine.catalog_updated=time.monotonic()
                print('MetaApi: loaded '+str(len(directory))+' broker symbols',flush=True)
        except Exception as exc:
            with engine.lock: engine.catalog_status='Directory unavailable: '+type(exc).__name__
            print('MetaApi directory: '+error_detail(exc),flush=True)
        if not active(engine,symbol,revision): return
        status(engine,'Creating streaming connection')
        try:
            connection=account.get_streaming_connection()
            connection.add_synchronization_listener(Listener())
            await connection.connect()
            await connection.wait_synchronized()
            await connection.subscribe_to_market_data(symbol,[{'type':'quotes'}])
            if not active(engine,symbol,revision): return
            status(engine,'Streaming subscribed; waiting for fresh quotes','METAAPI PAPER' if symbol==engine.paper_symbol else 'METAAPI STREAM MONITOR')
            ready=True
            while active(engine,symbol,revision): await asyncio.sleep(.5)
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
        await rest_feed(engine,token,account_id,symbol,region,revision)

def live_worker(engine,token,account_id,symbol):
    while True:
        with engine.lock: symbol,revision=engine.symbol,engine.revision
        try: asyncio.run(feed(engine,token,account_id,symbol,revision))
        except Exception as exc:
            with engine.lock:
                engine.mode='paused'
                engine.source='METAAPI CONNECTING'
                engine.feed='Connection interrupted ('+type(exc).__name__+'); retrying'
                engine.event('Feed interruption; new entries paused.')
            print('MetaApi connection: '+error_detail(exc),flush=True)
        for _ in range(40):
            if not active(engine,symbol,revision): break
            time.sleep(.5)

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

def account_monitor(engine,token,account):
    while True:
        time.sleep(2)
        with engine.lock:
            due=engine.trading_mode=='live_setup' and engine.region and not engine.preflight_busy and (not engine.preflight or time.time()-engine.preflight['checked_at']>=60)
            # Avoid rapid retries after a failure.
            due=due and time.monotonic()-getattr(engine,'last_account_check',-1e9)>=60
        if due:
            try: schedule_preflight(engine,token,account)
            except ValueError: pass

def main():
    password=os.environ.get('APP_PASSWORD','')
    if len(password)<16: raise SystemExit('Set APP_PASSWORD (16+ characters) before starting.')
    token=os.environ.get('METAAPI_TOKEN',''); account=os.environ.get('METAAPI_ACCOUNT_ID','')
    symbol=os.environ.get('METAAPI_SYMBOL','XAUUSD')
    synthetic=os.environ.get('SYNTHETIC_TEST')=='1'
    if not synthetic and not (token and account): raise SystemExit('Set MetaApi credentials, or SYNTHETIC_TEST=1 for UI testing.')
    engine=Engine('SYNTHETIC' if synthetic else 'METAAPI PAPER'); engine.symbol=symbol
    engine.paper_symbol=symbol if symbol=='XAUUSD' else None
    engine.revision=0; engine.broker_symbols=[]; engine.catalog_status='Awaiting broker directory'; engine.catalog_updated=-1e12
    engine.trading_mode='paper'; engine.region=None; engine.account_identity={}; engine.preflight=None; engine.preflight_status='Not checked'; engine.preflight_busy=False; engine.plan_currency=None
    engine.live_plan={'lot':.01,'loss_limit':None,'max_positions':1}
    threading.Thread(target=test_feed if synthetic else live_worker,args=(engine,) if synthetic else (engine,token,account,symbol),daemon=True).start()
    threading.Thread(target=watchdog,args=(engine,),daemon=True).start()
    if not synthetic: threading.Thread(target=account_monitor,args=(engine,token,account),daemon=True).start()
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
                self.send(200,state_snapshot(engine))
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
                        if engine.trading_mode!='paper':
                            raise ValueError('Live order execution is locked; no real orders can be sent')
                        if obj['action']=='start' and (engine.source not in ('SYNTHETIC','METAAPI PAPER') or engine.symbol!=engine.paper_symbol):
                            raise ValueError('Start unavailable until streaming is ready; REST is monitoring only')
                        engine.command(obj['action'])
                elif self.path=='/settings': engine.configure(obj)
                elif self.path=='/symbol':
                    select_symbol(engine,obj['symbol'])
                    if engine.trading_mode=='live_setup' and not synthetic and engine.region and not engine.preflight_busy:
                        schedule_preflight(engine,token,account)
                elif self.path=='/mode':
                    set_trading_mode(engine,obj['mode'])
                    if obj['mode']=='live_setup' and not synthetic and engine.region and not engine.preflight_busy:
                        schedule_preflight(engine,token,account)
                elif self.path=='/preflight':
                    if engine.trading_mode!='live_setup': raise ValueError('Select Live setup first')
                    if synthetic: raise ValueError('Broker checks unavailable in synthetic mode')
                    schedule_preflight(engine,token,account)
                elif self.path=='/live-plan': save_live_plan(engine,obj)
                else: self.send(404,{'error':'Not found'}); return
                self.send(200,state_snapshot(engine))
            except (ValueError,KeyError,TypeError) as exc: self.send(400,{'error':str(exc)})
    server=ThreadingHTTPServer(('0.0.0.0',int(os.environ.get('PORT','10000'))),Handler)
    print('Quantum Sniper Pro: paper service started',flush=True)
    server.serve_forever()
if __name__=='__main__': main()
