"""Research-only tick strategy and paper execution. No real order functions."""
import math, time, threading, statistics
from collections import deque
from dataclasses import dataclass, asdict

@dataclass
class Settings:
    lot: float = .01
    initial: int = 3
    maximum: int = 8
    hold: float = 4
    target: float = .35
    loss: float = .45
    daily_loss: float = 5
    daily_target: float = 10
    max_spread: float = .25
    commission: float = 7
    slippage: float = .03
    min_edge: float = .04
    cooldown: float = .75
    contract: float = 100
    direction: str = 'both'
    window: float = 2
    noise: float = 1.5
    def validate(self):
        for key,val in asdict(self).items():
            if key!='direction' and (isinstance(val,bool) or not isinstance(val,(int,float)) or not math.isfinite(val)):
                raise ValueError('Invalid '+key)
        if self.direction not in ('both','buy','sell'): raise ValueError('Invalid direction')
        if not (.01<=self.lot<=1 and abs(self.lot*100-round(self.lot*100))<1e-7): raise ValueError('Lot must be in 0.01 increments')
        if not (1<=self.initial<=self.maximum<=8 and self.initial==int(self.initial) and self.maximum==int(self.maximum)): raise ValueError('Position limit: 1–8')
        if not (1<=self.hold<=10 and self.cooldown>=.25 and self.contract>0 and self.commission>=0 and self.slippage>=0 and self.min_edge>=0): raise ValueError('Invalid timing/cost')
        if not (1<=self.window<=10 and .5<=self.noise<=5): raise ValueError('Invalid signal lookback or noise multiplier')
        if min(self.target,self.loss,self.daily_loss,self.daily_target,self.max_spread)<=0: raise ValueError('Limits must be positive')
        return self

class Engine:
    def __init__(self, source='SYNTHETIC'):
        self.lock=threading.RLock(); self.source=source; self.settings=Settings()
        self.mode='stopped'; self.feed='Waiting for quotes'; self.quote=None; self.ticks=deque(maxlen=600)
        self.positions=[]; self.history=deque(maxlen=300); self.events=deque(maxlen=60)
        self.total=0.; self.wins=0; self.count=0; self.day=time.strftime('%Y-%m-%d',time.gmtime())
        self.day_pnl=0.; self.last_entry=-1e9; self.last_close=-1e9; self.score=0.; self.edge=0.; self.signal='WAIT'; self.reason='Start the paper engine'; self.id=0
        self.emergency=False; self.symbol='XAUUSD'; self.gross_win=0.; self.gross_loss=0.; self.duration_sum=0.; self.peak=0.; self.drawdown=0.; self.costs=0.
    def event(self, message):
        self.events.appendleft({'time':time.strftime('%H:%M:%S',time.gmtime()),'message':message})
    def configure(self,data):
        with self.lock:
            if self.mode=='running' or self.positions: raise ValueError('Stop and flatten paper positions before editing')
            allowed=asdict(self.settings)
            if set(data)-set(allowed): raise ValueError('Unknown setting')
            candidate=Settings(**{**allowed,**data}).validate(); self.settings=candidate
    def command(self, action):
        with self.lock:
            if action=='start':
                if self.quote is None or time.monotonic()-self.quote['t']>5: raise ValueError('Wait for fresh market quotes')
                if self.emergency: raise ValueError('Emergency stop is pending; wait for a fresh quote')
                if self.day_pnl<=-self.settings.daily_loss or self.day_pnl>=self.settings.daily_target: raise ValueError('UTC daily limit reached')
                self.mode='running'; self.event('Paper trading started')
            elif action=='profit':
                if not self.quote or time.monotonic()-self.quote['t']>5: raise ValueError('Wait for fresh market quotes')
                q=self.quote
                for p in self.positions[:]:
                    if self.pnl(p,q['bid'],q['ask'])>0: self.close(p,q['bid'],q['ask'],time.monotonic(),'Manual take profit')
                self.event('Positive paper positions closed')
            elif action=='pause':
                self.mode='paused'; self.event('New entries paused; exits remain active')
            elif action in ('stop','flatten'):
                self.mode='stopped'; self.emergency=bool(self.positions); self.event('Stopped; paper positions close on next quote')
            else: raise ValueError('Unknown action')
    def pnl(self,p,bid,ask):
        s=self.settings; exitprice=(bid-s.slippage) if p['side']=='buy' else (ask+s.slippage)
        return (exitprice-p['entry'])*(1 if p['side']=='buy' else -1)*s.lot*s.contract-s.commission*s.lot
    def close(self,p,bid,ask,t,reason):
        result=self.pnl(p,bid,ask); self.total+=result; self.day_pnl+=result
        self.count+=1; self.wins+=int(result>0)
        self.gross_win+=max(result,0); self.gross_loss+=max(-result,0); self.duration_sum+=max(0,t-p['opened'])
        self.costs+=self.settings.lot*(self.settings.commission+self.settings.contract*(2*self.settings.slippage+(p.get('entry_spread',0)+(ask-bid))/2))
        self.peak=max(self.peak,self.total); self.drawdown=max(self.drawdown,self.peak-self.total)
        self.history.appendleft({**p,'duration':round(t-p['opened'],3),'net':round(result,4),'reason':reason,'exit_price':(bid-self.settings.slippage) if p['side']=='buy' else (ask+self.settings.slippage),'exit_time':time.time()})
        self.positions.remove(p); self.last_close=t
    def open(self,side,bid,ask,t,n):
        for _ in range(n):
            self.id+=1
            self.positions.append({'id':self.id,'side':side,'entry':ask+self.settings.slippage if side=='buy' else bid-self.settings.slippage,'opened':t,'entry_time':time.time(),'lot':self.settings.lot,'entry_spread':ask-bid})
        self.last_entry=t; self.event(f'Paper {side.upper()} × {n}')
    def tick(self,bid,ask,t=None):
        t=time.monotonic() if t is None else t
        if not (math.isfinite(bid) and math.isfinite(ask) and 0<bid<=ask): return
        with self.lock:
            if self.quote and t<=self.quote['t']: return
            day=time.strftime('%Y-%m-%d',time.gmtime())
            if day!=self.day: self.day=day; self.day_pnl=0
            self.quote={'bid':bid,'ask':ask,'t':t}; self.feed='Quote received'
            mid=(bid+ask)/2; self.ticks.append((t,mid))
            s=self.settings
            for p in self.positions[:]:
                net=self.pnl(p,bid,ask)
                reason='Manual stop' if self.emergency else ('Target' if net>=s.target else 'Loss limit' if net<=-s.loss else 'Time exit' if t-p['opened']>=s.hold else None)
                if reason: self.close(p,bid,ask,t,reason)
            self.emergency=False
            floating=sum(self.pnl(p,bid,ask) for p in self.positions)
            if self.day_pnl+floating<=-s.daily_loss or self.day_pnl+floating>=s.daily_target:
                if self.mode!='stopped': self.event('UTC daily equity limit reached')
                self.mode='stopped'
                for p in self.positions[:]: self.close(p,bid,ask,t,'Daily limit')
                self.reason='Daily limit reached'; return
            self.signal='WAIT'; self.edge=0
            if self.mode!='running': self.reason='Not accepting new entries'; return
            if ask-bid>s.max_spread: self.reason='Spread filter'; return
            samples=[(a,b) for a,b in self.ticks if a>=t-s.window]
            if len(samples)<6 or samples[-1][0]-samples[0][0]<.6: self.reason='Collecting ticks'; return
            xs=[a-samples[0][0] for a,b in samples]; ys=[b for a,b in samples]
            xm=statistics.mean(xs); ym=statistics.mean(ys); variance=sum((x-xm)**2 for x in xs)
            slope=sum((x-xm)*(y-ym) for x,y in zip(xs,ys))/max(variance,1e-9)
            residual=math.sqrt(statistics.mean((y-(ym+slope*(x-xm)))**2 for x,y in zip(xs,ys)))
            projection=slope*min(s.hold,2)
            self.score=projection; cost=(ask-bid)+2*s.slippage+s.commission/s.contract
            self.edge=abs(projection)-cost
            side='buy' if projection>0 else 'sell'
            if self.edge<max(s.min_edge,residual*s.noise): self.reason='Estimated move below costs/noise'; return
            if s.direction!='both' and s.direction!=side: self.reason='Direction filter'; return
            self.signal=side.upper()
            if t-max(self.last_entry,self.last_close)<s.cooldown: self.reason='Cooldown'; return
            available=s.maximum-len(self.positions)
            if not available: self.reason='Position cap'; return
            if any(p['side']!=side for p in self.positions): self.reason='Waiting for opposing paper positions to exit'; return
            # Add one position only if all existing positions in this cycle are net positive.
            n=min(int(s.initial),int(available)) if not self.positions else (1 if all(self.pnl(p,bid,ask)>0 for p in self.positions) else 0)
            # Reserve modeled loss plus current floating cost before adding positions.
            budget=s.daily_loss+self.day_pnl+floating
            while n and (n+len(self.positions))*max(s.loss,cost*s.contract*s.lot)>budget: n-=1
            if n: self.open(side,bid,ask,t,n); self.reason='Signal passed research filters'
            else: self.reason='Risk budget or profitable-add filter'
    def state(self):
        with self.lock:
            q=self.quote; age=time.monotonic()-q['t'] if q else None
            floating=sum(self.pnl(p,q['bid'],q['ask']) for p in self.positions) if q else 0
            return {'symbol':self.symbol,'gross_win':self.gross_win,'gross_loss':self.gross_loss,'costs':self.costs,'duration_sum':self.duration_sum,'drawdown':self.drawdown,'projection':self.score,'source':self.source,'mode':self.mode,'feed':self.feed,'age':age,'bid':q['bid'] if q else None,'ask':q['ask'] if q else None,'spread':q['ask']-q['bid'] if q else None,'settings':asdict(self.settings),'pnl':self.total,'daily':self.day_pnl,'floating':floating,'wins':self.wins,'count':self.count,'signal':self.signal,'edge':self.edge,'reason':self.reason,'positions':[dict(p,net=self.pnl(p,q['bid'],q['ask']),age=max(0,time.monotonic()-p['opened'])) for p in self.positions] if q else [],'history':list(self.history),'events':list(self.events),'prices':[b for a,b in self.ticks if q and a>=q['t']-60][-600:],'pending':self.emergency}
