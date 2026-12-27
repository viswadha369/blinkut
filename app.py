import os, uuid, json, time, hmac, hashlib, logging
from contextlib import contextmanager
from fastapi import FastAPI, HTTPException, Header, Request, Depends
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, Field
import psycopg, redis
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
app=FastAPI(title='Blinkut Flash Sale',version='1.0')
r=redis.Redis.from_url(os.environ['REDIS_URL'],decode_responses=True)
requests=Counter('blinkut_requests','HTTP requests',['route','status']); latency=Histogram('blinkut_latency_seconds','HTTP latency',['route']);
def uid(): return str(uuid.uuid4())
def db(): return psycopg.connect(os.environ['DATABASE_URL'],row_factory=dict_row)
def event(c,typ,payload,corr):
 c.execute('INSERT INTO outbox(id,type,payload,correlation) VALUES (%s,%s,%s,%s)',(uid(),typ,Jsonb(payload),corr))
def stockevent(c,row,corr):
 event(c,'StockChanged',{'store_id':row['store_id'],'product_id':row['product_id'],'available':row['available'],'version':row['version']},corr)
@app.middleware('http')
async def metrics(req,call):
 start=time.monotonic(); corr=req.headers.get('X-Correlation-ID',uid())[:128]; req.state.corr=corr
 resp=await call(req); route=getattr(req.scope.get('route'),'path','unknown'); requests.labels(route,str(resp.status_code)).inc(); latency.labels(route).observe(time.monotonic()-start); resp.headers['X-Correlation-ID']=corr
 logging.warning(json.dumps({'route':route,'status':resp.status_code,'correlation':corr,'duration_ms':round((time.monotonic()-start)*1000,2)})); return resp
@app.get('/metrics')
def metrics_endpoint(): return Response(generate_latest(),media_type=CONTENT_TYPE_LATEST)
class Setup(BaseModel):
 store_id:str; product_id:str; stock:int=Field(ge=0); users:int=Field(ge=1,le=100000)
class Reserve(BaseModel):
 store_id:str; product_id:str; qty:int=Field(gt=0)
class Checkout(BaseModel): reservation_id:uuid.UUID
class Payment(BaseModel): order_id:uuid.UUID; status:str

def auth(authorization:str=Header(default='')):
 if not authorization.startswith('Bearer '): raise HTTPException(401,'Bearer token required')
 with db() as c: row=c.execute('SELECT id FROM users WHERE token=%s',(authorization[7:],)).fetchone()
 if not row: raise HTTPException(401,'Invalid token')
 return row['id']
# Shared fixed-window limiter; Redis failure fails closed for writes.
def admit(key,limit):
 try:
  n=r.eval("local n=redis.call('INCR',KEYS[1]); if n==1 then redis.call('EXPIRE',KEYS[1],1) end; return n",1,'limit:'+key)
 except redis.RedisError: raise HTTPException(503,'Admission unavailable')
 if n>limit: raise HTTPException(429,'Waiting room: retry shortly',headers={'Retry-After':'1'})
@app.post('/api/eval/setup')
def setup(b:Setup):
 if os.getenv('EVAL_ENABLED','false').lower()!='true': raise HTTPException(404)
 users=[{'id':uid(),'token':uid()} for _ in range(b.users)]
 with db() as c:
  # Never reset a live key: prevents evaluation setup from corrupting active reservations.
  row=c.execute('INSERT INTO inventory(store_id,product_id,available) VALUES (%s,%s,%s) ON CONFLICT DO NOTHING RETURNING *',(b.store_id,b.product_id,b.stock)).fetchone()
  if not row: raise HTTPException(409,'Use a fresh store/product pair')
  for u in users: c.execute('INSERT INTO users VALUES (%s,%s)',(u['id'],u['token']))
  c.execute('INSERT INTO catalog VALUES (%s,%s,%s,%s)',(b.store_id,b.product_id,b.stock,0)); stockevent(c,row,'setup')
 return {'users':users}
@app.get('/api/stores/{storeId}/products')
def products(storeId:str):
 # Cache is invalidated by the catalog consumer after commit; short TTL bounds stale reads.
 key='catalog:'+storeId
 try:
  cached=r.get(key)
  if cached: return json.loads(cached)
 except redis.RedisError: pass
 with db() as c: rows=c.execute('SELECT * FROM catalog WHERE store_id=%s',(storeId,)).fetchall()
 result={'products':rows}
 try: r.setex(key,2,json.dumps(result))
 except redis.RedisError: pass
 return result
@app.post('/api/cart/reserve')
def reserve(b:Reserve,req:Request,user=Depends(auth)):
 admit('reserve:'+b.store_id+':'+b.product_id,int(os.getenv('RESERVE_RPS','500')))
 rid=uid()
 with db() as c:
  row=c.execute('UPDATE inventory SET available=available-%s,version=version+1 WHERE store_id=%s AND product_id=%s AND available>=%s RETURNING *',(b.qty,b.store_id,b.product_id,b.qty)).fetchone()
  if not row: raise HTTPException(409,'Sold out')
  c.execute("INSERT INTO reservations VALUES (%s,%s,%s,%s,%s,'HELD',clock_timestamp()+interval '60 seconds')",(rid,user,b.store_id,b.product_id,b.qty)); stockevent(c,row,req.state.corr)
 return {'reservation_id':rid}
@app.post('/api/checkout')
def checkout(b:Checkout,req:Request,idem:str=Header(alias='Idempotency-Key'),user=Depends(auth)):
 if not idem or len(idem)>200: raise HTTPException(400,'Invalid idempotency key')
 with db() as c:
  # Serialize same-user keys and reservation checkout; unique constraints are the final guard.
  c.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,0))',(str(user)+':'+idem,))
  old=c.execute('SELECT * FROM orders WHERE user_id=%s AND idem=%s',(user,idem)).fetchone()
  if old:
   if old['reservation_id']!=b.reservation_id: raise HTTPException(409,'Key reused with different payload')
   return {'id':old['id'],'status':old['status']}
  res=c.execute('SELECT * FROM reservations WHERE id=%s AND user_id=%s FOR UPDATE',(b.reservation_id,user)).fetchone()
  if res: res['valid']=c.execute('SELECT %s::timestamptz > clock_timestamp() AS valid',(res['expires_at'],)).fetchone()['valid']
  if not res or res['status']!='HELD' or not res['valid']: raise HTTPException(409,'Reservation unavailable')
  if c.execute('SELECT id FROM orders WHERE reservation_id=%s',(b.reservation_id,)).fetchone(): raise HTTPException(409,'Already checked out')
  oid=uid(); c.execute("INSERT INTO orders VALUES (%s,%s,%s,%s,'PENDING')",(oid,user,b.reservation_id,idem)); c.execute("INSERT INTO payments VALUES (%s,'PENDING',%s)",(oid,oid)); event(c,'PaymentRequested',{'order_id':oid},req.state.corr)
 return {'id':oid,'status':'PENDING'}
@app.get('/api/orders/{id}')
def order(id:uuid.UUID,user=Depends(auth)):
 with db() as c: row=c.execute('SELECT id,status FROM orders WHERE id=%s AND user_id=%s',(id,user)).fetchone()
 if not row: raise HTTPException(404)
 return row
@app.post('/api/payments/webhook')
async def webhook(req:Request,x_signature:str=Header(default='')):
 raw=await req.body()
 try:
  parts=dict(x.split('=',1) for x in x_signature.split(',')); t=parts['t']; sig=hmac.new(os.environ['WEBHOOK_SECRET'].encode(),t.encode()+b'.'+raw,hashlib.sha256).hexdigest()
  if abs(time.time()-int(t))>300 or not hmac.compare_digest(sig,parts['v1']): raise ValueError()
  b=Payment.model_validate_json(raw)
  if b.status not in ('SUCCEEDED','FAILED'): raise ValueError()
 except (ValueError,KeyError): raise HTTPException(400,'Invalid webhook')
 with db() as c:
  # Lock reservation first everywhere; expiry and confirmation cannot both win.
  row=c.execute('SELECT reservation_id FROM orders WHERE id=%s',(b.order_id,)).fetchone()
  if not row: raise HTTPException(404)
  res=c.execute('SELECT * FROM reservations WHERE id=%s FOR UPDATE',(row['reservation_id'],)).fetchone()
  res['valid']=c.execute('SELECT %s::timestamptz > clock_timestamp() AS valid',(res['expires_at'],)).fetchone()['valid']
  o=c.execute('SELECT * FROM orders WHERE id=%s FOR UPDATE',(b.order_id,)).fetchone()
  if o['status']!='PENDING': return {'status':o['status']}
  corr=req.state.corr
  if b.status=='SUCCEEDED' and res['status']=='HELD' and res['valid']:
   c.execute("UPDATE reservations SET status='CONFIRMED' WHERE id=%s",(res['id'],)); status='CONFIRMED'
  else:
   if res['status']=='HELD': release(c,res,'EXPIRED' if not res['valid'] else 'RELEASED',corr)
   status='EXPIRED' if not res['valid'] else 'FAILED'
  c.execute('UPDATE orders SET status=%s WHERE id=%s',(status,b.order_id)); c.execute('UPDATE payments SET status=%s WHERE order_id=%s',('REFUND_REQUIRED' if b.status=='SUCCEEDED' and status!='CONFIRMED' else b.status,b.order_id)); event(c,'OrderFinalized',{'order_id':str(b.order_id),'status':status},corr)
  if b.status=='SUCCEEDED' and status!='CONFIRMED': event(c,'RefundRequested',{'order_id':str(b.order_id)},corr)
 return {'status':status}
def release(c,res,status,corr):
 c.execute('UPDATE reservations SET status=%s WHERE id=%s',(status,res['id']))
 row=c.execute('UPDATE inventory SET available=available+%s,version=version+1 WHERE store_id=%s AND product_id=%s RETURNING *',(res['qty'],res['store_id'],res['product_id'])).fetchone(); stockevent(c,row,corr)
