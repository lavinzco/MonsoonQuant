"""BMNR mainnet pilot. Public preview unless explicitly armed."""
import argparse, asyncio, json, logging, os, re, secrets, signal, time, traceback
from decimal import Decimal as D, ROUND_CEILING
from pathlib import Path

URL='https://mainnet.zklighter.elliot.ai'
MARKET=123
SNDK=11649
CAP=D('15')
EXPIRY_SECONDS=310
clock=time.monotonic
stop=False
file=None

class SafetyError(RuntimeError):pass

def check(ok,msg):
    if not ok:raise SafetyError(msg)

def diagnostic(err=None,response=None):
    # Never serialize request objects, headers, signed payloads or arbitrary exceptions.
    code=getattr(response,'code',None)
    msg=getattr(response,'message',None)
    if isinstance(err,SafetyError):return dict(reason=str(err))
    raw=err if isinstance(err,str) else getattr(err,'body',None)
    if isinstance(raw,(bytes,str)):
        if isinstance(raw,bytes):raw=raw.decode(errors='replace')
        try:
            body=json.loads(raw[raw.index('{'):])
            if isinstance(body,dict):
                code=body.get('code',code)
                msg=body.get('message',msg)
        except ValueError:
            if isinstance(err,str):msg=raw
    result={}
    if isinstance(code,int):result['code']=code
    status=getattr(err,'status',None)
    if isinstance(status,int):result['http']=status
    if isinstance(msg,str) and re.fullmatch(r'[a-zA-Z0-9 .,():_/-]{1,180}',msg) and not re.search(
            r'(?i)auth|token|secret|private|signature|bearer|https?://|[a-z0-9_-]{24,}',msg):
        result['reason']=msg
    return result

def failure(event,exc):
    frames=[f for f in traceback.extract_tb(exc.__traceback__) if f.filename==__file__ and f.name!='check']
    frame=frames[-1] if frames else None
    log(event,error=type(exc).__name__,stage=frame.name if frame else None,
        line=frame.lineno if frame else None,**diagnostic(exc))

def log(event,**data):
    line=json.dumps(dict(ts=time.time(),event=event,**data),default=str)
    print(line,flush=True)
    if file:
        print(line,file=file,flush=True)
        os.fsync(file.fileno())

def quote(bid,ask):
    check(0<bid<ask and ask/bid<=D('1.01'),'invalid/wide book')
    check(bid*1000==int(bid*1000),'price precision')
    size=int(CAP*1000/bid)
    check(size>=250 and 10<=size*bid/1000<=CAP,'invalid notional')
    return size,int(bid*1000)

async def book(api):
    t=clock()
    b=await api.order_book_orders(MARKET,5,_request_timeout=2.0)
    check(clock()-t<1 and b.code==200,'stale book')
    bid=max(D(x.price) for x in b.bids)
    ask=min(D(x.price) for x in b.asks)
    check(0<bid<ask,'crossed')
    return bid,ask

def concurrent(x,registry=None,account_index=None):
    if registry is not None:
        return registry.is_confirmed_external_position(x,account_index)
    return x.market_id==SNDK and x.symbol=='SNDK'

class OwnershipRegistry:
    """共享账户归属映射：登记策略、账户、标的与客户订单号范围，禁止同标的不可拆分共用。"""
    def __init__(self,entries=None):
        # entries: list of dict(strategy, account_index, market_id, symbol, verified=True, client_order_range=None)
        self.entries=list(entries or [])

    @classmethod
    def default_for_account(cls,account_index):
        return cls([dict(strategy='qfex_lighter_0fee_arb',account_index=account_index,
                         market_id=SNDK,symbol='SNDK',verified=True)])

    def validate_isolation(self,account_index,own_market_id=MARKET,own_symbol='BMNR'):
        for e in self.entries:
            if e.get('account_index') not in (None,account_index):continue
            if e.get('market_id')==own_market_id or e.get('symbol')==own_symbol:
                raise SafetyError(f"same-symbol shared account conflict: {own_symbol} claimed by {e.get('strategy')}")

    def match_external(self,market_id,symbol=None,account_index=None):
        for e in self.entries:
            if not e.get('verified',False):continue
            if e.get('account_index') not in (None,account_index):continue
            if e.get('market_id')==market_id and (symbol is None or e.get('symbol')==symbol):
                if e.get('market_id')==MARKET:continue
                return e
        return None

    def is_confirmed_external_position(self,pos,account_index=None):
        return self.match_external(getattr(pos,'market_id',None),getattr(pos,'symbol',None),account_index) is not None

    def is_confirmed_external_order(self,order,account_index=None):
        return self.match_external(getattr(order,'market_index',None),None,account_index) is not None

    def external_market_ids(self,account_index=None):
        return {e['market_id'] for e in self.entries
                if e.get('verified',False) and e.get('account_index') in (None,account_index)
                and e.get('market_id')!=MARKET}

def pending(a,registry=None,account_index=None):
    return max(0,a.pending_order_count-sum(p.pending_order_count for p in a.positions if concurrent(p,registry,account_index)))

def position(account,registry=None,account_index=None):
    qty=D(0)
    for x in account.positions:
        if concurrent(x,registry,account_index):continue
        amount=D(x.position)
        if amount:
            check(x.market_id==MARKET and x.sign==1 and amount>0,'unexpected position')
            qty+=amount
    return qty

class Client:
    def __init__(self,sdk,registry=None,min_account_equity_ratio=D('0.25')):
        self.idx=int(os.environ['LIGHTER_ACCOUNT_INDEX'])
        self.key=int(os.environ['LIGHTER_API_KEY_INDEX'])
        check(4<=self.key<=254 and self.idx>=0,'invalid key slot')
        self.registry=registry if registry is not None else OwnershipRegistry.default_for_account(self.idx)
        self.registry.validate_isolation(self.idx,MARKET,'BMNR')
        self.min_account_equity_ratio=D(min_account_equity_ratio)
        self.s=sdk.SignerClient(url=URL,account_index=self.idx,
            api_private_keys={self.key:os.environ.pop('LIGHTER_API_PRIVATE_KEY')},
            nonce_management_type=sdk.nonce_manager.NonceManagerType.API)
        self.api=self.s.order_api
        self.account=sdk.AccountApi(self.s.api_client)

    def _registry(self):
        return getattr(self,'registry',None)

    def auth(self):
        token,err=self.s.create_auth_token_with_expiry(api_key_index=self.key)
        check(token and not err,'auth failed')
        return dict(authorization=token,account_index=self.idx,_request_timeout=2.0)

    async def state(self):
        r=await self.account.account(by='index',value=str(self.idx),_request_timeout=2.0)
        check(r.code==200 and len(r.accounts)==1 and r.accounts[0].account_index==self.idx,'account mismatch')
        a=r.accounts[0]
        orders=await self.api.account_active_orders(**self.auth())
        check(orders.code==200,'order query failed')
        reg=self._registry()
        excluded=reg.external_market_ids(self.idx) if reg is not None else {SNDK}
        return a,[o for o in orders.orders if o.market_index not in excluded]

    def classify_exposure(self,a,orders):
        """区分三类敞口：本策略(own)、已确认外部策略(confirmed_external)、未知敞口(unknown)。"""
        reg=self._registry()
        idx=getattr(self,'idx',None)
        if reg is not None:
            reg.validate_isolation(idx,MARKET,'BMNR')
        own_pos,ext_pos,unk_pos=[],[],[]
        own_counts,unk_counts=[],[]
        for x in a.positions:
            amt=D(x.position)
            entry=(x.symbol,x.market_id,getattr(x,'sign',None),x.position)
            if x.market_id==MARKET:
                if amt:own_pos.append(entry)
                if getattr(x,'open_order_count',0) or getattr(x,'pending_order_count',0):
                    own_counts.append((x.symbol,x.open_order_count,x.pending_order_count))
            elif concurrent(x,reg,idx):
                if amt:
                    owner=reg.match_external(x.market_id,x.symbol,idx)['strategy'] if reg else 'qfex_lighter_0fee_arb'
                    ext_pos.append(dict(strategy=owner,symbol=x.symbol,market_id=x.market_id,sign=x.sign,position=str(x.position)))
            else:
                if amt:unk_pos.append(entry)
                if getattr(x,'open_order_count',0) or getattr(x,'pending_order_count',0):
                    unk_counts.append((x.symbol,x.open_order_count,x.pending_order_count))
        own_orders=[o for o in orders if getattr(o,'market_index',None)==MARKET]
        unk_orders=[o for o in orders if getattr(o,'market_index',None)!=MARKET and not (reg.is_confirmed_external_order(o,idx) if reg else getattr(o,'market_index',None)==SNDK)]
        return dict(own_positions=own_pos,confirmed_external=ext_pos,unknown_positions=unk_pos,
                    own_orders=own_orders,unknown_orders=unk_orders,own_counts=own_counts,unknown_counts=unk_counts)

    async def flat(self):
        reg=self._registry()
        idx=getattr(self,'idx',None)
        for attempt in range(7):
            a,orders=await self.state()
            c=self.classify_exposure(a,orders)
            pend=pending(a,reg,idx)
            blocking_positions=c['own_positions']+c['unknown_positions']
            blocking_orders=c['own_orders']+c['unknown_orders']
            blocking_counts=c['own_counts']+c['unknown_counts']
            if not (blocking_positions or blocking_orders or pend or blocking_counts):break
            log('not_flat',own_positions=c['own_positions'],unknown_positions=c['unknown_positions'],
                confirmed_external=c['confirmed_external'],active=len(blocking_orders),
                pending=pend,counts=blocking_counts)
            if c['unknown_positions'] or c['unknown_orders']:
                raise SafetyError(f"non-SNDK unknown exposure: positions={c['unknown_positions']} orders={len(c['unknown_orders'])}")
            if attempt==6 or blocking_positions or blocking_orders:
                raise SafetyError(f"non-SNDK exposure: own_positions={c['own_positions']} orders={len(blocking_orders)}")
            await asyncio.sleep(.5)
        avail=D(a.available_balance)
        equity=D(getattr(a,'total_asset_value',a.available_balance))
        min_ratio=getattr(self,'min_account_equity_ratio',D('0'))
        if equity>0 and min_ratio>0 and avail/equity<min_ratio:
            raise SafetyError(f"account margin protection triggered: available={avail} equity={equity}")
        log('flat',confirmed_external=c['confirmed_external'],account=idx,available=a.available_balance,equity=a.total_asset_value)
        return avail

    async def terminal(self,cid):
        r=await self.api.account_inactive_orders(**self.auth(),limit=20,market_id=MARKET)
        check(r.code==200,'history unavailable')
        for o in r.orders:
            if o.client_order_index==cid and o.market_index==MARKET and o.owner_account_index==self.idx:
                if o.status=='filled' or o.status.startswith('canceled'):return o

    async def send(self,cid,size,px,close):
        s=self.s
        expiry=0 if close else int(time.time()*1000)+EXPIRY_SECONDS*1000
        log('exit' if close else 'entry',client=cid,size=size,price=px,expiry_ms=expiry)
        start=clock()
        _,r,err=await asyncio.wait_for(s.create_order(market_index=MARKET,client_order_index=cid,
            base_amount=size,price=px,is_ask=close,order_type=s.ORDER_TYPE_LIMIT,
            time_in_force=s.ORDER_TIME_IN_FORCE_IMMEDIATE_OR_CANCEL if close else s.ORDER_TIME_IN_FORCE_POST_ONLY,
            reduce_only=close,order_expiry=expiry),3)
        if err or not r or r.code!=200:
            log('submit_error',client=cid,reduce_only=close,ms=round((clock()-start)*1000),
                **diagnostic(err,r))
            raise SafetyError('unconfirmed submit')
        log('ack',client=cid,tx=r.tx_hash,ms=round((clock()-start)*1000))

async def run(c,session=None):
    global file
    if session is None and Path('bmnr-once.jsonl').exists():raise FileExistsError('already attempted')
    check(await c.flat()>=CAP,'insufficient balance')
    cid=secrets.randbelow(2**46-1)+1
    check(not await c.terminal(cid),'client collision')
    bid,ask=await book(c.api)
    size,px=quote(bid,ask)
    check(not stop,'shutdown')
    if session is None:file=Path('bmnr-once.jsonl').open('x')
    else:session.begin()
    start=clock()
    try:await c.send(cid,size,px,False)
    except Exception as exc:
        if session:session.halted=True
        failure('reconcile_only',exc)
    done=None;next_cancel=0;known=None
    async def cancel():
        nonlocal next_cancel
        try:
            _,r,e=await asyncio.wait_for(c.s.cancel_order(MARKET,known),3)
            log('cancel',client=cid,accepted=bool(not e and r and r.code==200),**diagnostic(e,r))
        except Exception as exc:
            failure('cancel_error',exc)
        finally:
            next_cancel=clock()+2
    while clock()-start<EXPIRY_SECONDS+8:
        try:
            # Once observed, cancel by exchange ID even if the next account query stalls.
            remaining=start+9-clock()
            if known is not None and clock()>=next_cancel and (stop or remaining<=0):
                await cancel()
            if known is not None and remaining>0:
                try:a,orders=await asyncio.wait_for(c.state(),remaining)
                except TimeoutError:continue
            else:a,orders=await c.state()
            own=[o for o in orders if o.market_index==MARKET and o.client_order_index==cid
                 and o.owner_account_index==c.idx and not o.is_ask]
            if own:
                known=own[0].order_index
                if clock()>=next_cancel and (stop or (session and session.halted) or any(D(p.position) for p in a.positions if p.market_id==MARKET) or clock()-start>=9):
                    await cancel()
            else:
                known=None
                done=await c.terminal(cid)
                if done:break
                # A delayed receipt is not proof of ownership. Keep reconciling it.
                if session and clock()-start>=24:session.halted=True
        except Exception as exc:failure('poll_error',exc)
        await asyncio.sleep(.45 if clock()-start<24 else 3)
    if not done:
        raise SafetyError('entry unknown; inspect account')
    else:
        qty=D(done.filled_base_amount)
        log('entry_terminal',client=cid,status=done.status,filled=qty,quote=done.filled_quote_amount)
        if not qty:
            await c.flat()
            return
        fill=D(done.filled_quote_amount)/qty
    check(0<qty<=D(size)/1000,'invalid fill')
    # Start deadline at submission, even for partial fills or slow acknowledgements.
    while done and not stop and clock()-start<27 and not (session and session.halted):
        try:
            b,a=await book(c.api)
            log('sample',elapsed=round(clock()-start,3),bid=b,ask=a,fill=fill,
                mid_bp=((a+b)/2/fill-1)*10000,exit_bp=(b/fill-1)*10000-D('.4')-D('2.8')*b/fill)
            if session and session.mark(qty,fill,b):break
            if b<fill*D('.995'):break
        except Exception:break
        await asyncio.sleep(.85)
    exits=[]
    for _ in range(3):
        try:
            a,orders=await c.state()
            left=position(a)
            if not left and not exits:
                await asyncio.sleep(.5)
                continue
            if not left:
                await asyncio.sleep(.8)
                await c.flat()
                break
            check(not orders and not pending(a) and left<=qty and left*1000==int(left*1000),'exit mismatch')
            b,_ask=await book(c.api)
            if session:session.mark(left,fill,b)
            limit=int((b*995).to_integral_value(rounding=ROUND_CEILING))
            close_id=secrets.randbelow(2**46-1)+1
            exits.append(close_id)
            await c.send(close_id,int(left*1000),limit,True)
            await asyncio.sleep(1)
            o=await c.terminal(close_id)
            if o:log('exit_terminal',status=o.status,filled=o.filled_base_amount,quote=o.filled_quote_amount)
        except Exception as exc:failure('exit_check',exc)
        await asyncio.sleep(1)
    await c.flat()
    if session:await session.settle(c,qty,D(done.filled_quote_amount),exits)

LOSS_LIMIT=D('10')
MAKER=D('.00004')
TAKER=D('.00028')

class Session:
    def __init__(self):
        self.end=clock()+86400
        self.until=time.time()+86400
        self.halted=False
        self.loss=self.net=self.fees=self.volume=D(0)
        self.attempts=self.fills=0

    def remaining(self):
        return min(self.end-clock(),self.until-time.time())

    def ready(self):
        return not (stop or self.halted) and self.remaining()>45 and self.loss<LOSS_LIMIT

    def begin(self):
        check(self.ready() and 10<=time.time()%3600<3555,'outside entry window')
        self.attempts+=1

    def mark(self,qty,fill,bid):
        risk=self.loss+max(D(0),qty*(fill*(1+MAKER)-bid*(1-TAKER)))
        if risk>=LOSS_LIMIT:
            self.halted=True
            log('loss_stop',estimated_loss=risk)
        return self.halted

    async def settle(self,c,qty,cost,ids):
        check(ids and len(set(ids))==len(ids),'missing or duplicate exit')
        proceeds=sold=D(0)
        for cid in ids:
            o=await c.terminal(cid)
            check(o and o.is_ask,'exit not confirmed')
            sold+=D(o.filled_base_amount)
            proceeds+=D(o.filled_quote_amount)
        check(sold==qty and 0<cost<=CAP and proceeds>0,'unreconciled fill')
        fee=cost*MAKER+proceeds*TAKER
        pnl=proceeds-cost-fee
        self.loss+=max(D(0),-pnl)
        self.net+=pnl
        self.fees+=fee
        self.volume+=cost+proceeds
        self.fills+=1
        log('round_trip',qty=qty,buy=cost,sell=proceeds,estimated_fee=fee,estimated_net=pnl)
        if self.loss>=LOSS_LIMIT:
            self.halted=True
            log('loss_stop',estimated_loss=self.loss)

    def report(self,status):
        data=dict(status=status,until=self.until,attempts=self.attempts,filled_rounds=self.fills,
                  volume=self.volume,estimated_net=self.net,estimated_fees=self.fees,
                  cumulative_loss=self.loss,limit=LOSS_LIMIT,updated=time.time())
        log('summary',**data)
        path=Path('summary.tmp')
        path.write_text(json.dumps(data,default=str,indent=2))
        path.replace('summary.json')

async def day(c):
    global file
    s=Session()
    if os.getenv('BMNR_RESUME_ZERO')=='YES':
        old=json.loads(Path('summary.json').read_text())
        events=[json.loads(line) for line in Path('day.jsonl').read_text().splitlines()]
        attempts=[e['client'] for e in events if e['event']=='entry']
        canceled=[e['client'] for e in events if e['event']=='entry_terminal'
                  and e['status']=='canceled' and D(e['filled'])==0]
        check(old['status']=='error' and old['attempts']==len(attempts) and old['filled_rounds']==0
              and attempts==canceled and not any(e['event']=='exit' for e in events)
              and D(old['cumulative_loss'])==0 and old['until']==events[0]['until']
              and 45<old['until']-time.time()<=86400,'resume mismatch')
        s.until=old['until']
        s.end=clock()+s.until-time.time()
        s.attempts=old['attempts']
        Path('resumed.lock').touch(exist_ok=False)
        file=Path('day.jsonl').open('a')
    else:file=Path('day.jsonl').open('x')
    status='error'
    try:
        s.report('running')
        while s.ready():
            started=clock()
            if 10<=time.time()%3600<3554:
                before=s.attempts
                try:await run(c,s)
                except Exception as exc:
                    if before!=s.attempts:raise
                    if isinstance(exc,SafetyError) and str(exc) not in (
                        'invalid/wide book','crossed','stale book','outside entry window'):raise
                    failure('skip_preflight',exc)
                s.report('running')
            while s.ready() and clock()-started<60:
                await asyncio.sleep(min(1,60-(clock()-started)))
        await c.flat()
        status='safety_stop' if s.halted else 'stopped' if stop else 'complete'
    finally:
        s.report(status)

async def main():
    args=argparse.ArgumentParser()
    g=args.add_mutually_exclusive_group()
    for flag in ('account','live','day'):g.add_argument('--'+flag,action='store_true')
    args=args.parse_args()
    args.live=args.live or args.day
    if args.live:check(os.getenv('LIGHTER_LIVE')=='YES' and os.getenv('LIGHTER_MAINNET')=='YES','disabled')
    import lighter
    async with lighter.ApiClient(lighter.Configuration(host=URL)) as api:
        orders=lighter.OrderApi(api)
        r=await orders.order_books(market_id=MARKET,_request_timeout=5.0)
        m=next(x for x in r.order_books if x.market_id==MARKET)
        check(m.symbol=='BMNR' and m.status=='active' and m.market_type=='perp'
              and m.supported_size_decimals==m.supported_price_decimals==3
              and D(m.min_base_amount)<=D('.25') and D(m.min_quote_amount)<=10,'market changed')
        b,a=await book(orders)
        q,p=quote(b,a)
        log('preview',symbol=m.symbol,bid=b,ask=a,qty=D(q)/1000,usd=D(q)*p/1000000)
    if args.live or args.account:
        c=Client(lighter)
        try:
            check(not c.s.check_client(),'signer mismatch')
            if args.live:
                check(os.getenv('BMNR_FALLBACK_SECONDS')==str(EXPIRY_SECONDS),'expiry fallback not authorized')
                if args.day:
                    check(os.getenv('BMNR_DAY')=='10U','day disabled')
                    await day(c)
                else:await run(c)
            else:await c.flat()
        finally:await c.s.close()

def halt(*args):
    global stop
    stop=True

if __name__=='__main__':
    logging.disable(logging.CRITICAL)
    for sig in (signal.SIGTERM,signal.SIGINT):signal.signal(sig,halt)
    try:asyncio.run(main())
    except Exception as e:
        failure('halt',e)
        raise SystemExit(1)
