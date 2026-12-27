import os,time,json,uuid,hmac,hashlib,logging,threading
import pika,httpx
from app import db,event,release,r
logging.basicConfig(level=logging.INFO)
def log(msg,**kw): logging.info(json.dumps({'message':msg,**kw}))
def expire():
 while True:
  try:
   with db() as c:
    rows=c.execute("SELECT * FROM reservations WHERE status='HELD' AND expires_at<=clock_timestamp() ORDER BY expires_at FOR UPDATE SKIP LOCKED LIMIT 100").fetchall()
    for res in rows:
     release(c,res,'EXPIRED','expiry:'+str(res['id']))
     o=c.execute("UPDATE orders SET status='EXPIRED' WHERE reservation_id=%s AND status='PENDING' RETURNING id",(res['id'],)).fetchone()
     if o: event(c,'OrderFinalized',{'order_id':str(o['id']),'status':'EXPIRED'},'expiry:'+str(res['id']))
  except Exception: logging.exception('expiry')
  time.sleep(1)
def connect():
 p=pika.URLParameters(os.environ['AMQP_URL']); p.heartbeat=60; p.blocked_connection_timeout=10
 return pika.BlockingConnection(p)
def topology(ch):
 ch.exchange_declare(exchange='events',exchange_type='fanout',durable=True)
 for q in ['catalog','payment','notification']:
  ch.queue_declare(queue=q,durable=True); ch.queue_bind(queue=q,exchange='events')
def publish():
 while True:
  try:
   conn=connect(); ch=conn.channel(); topology(ch); ch.confirm_delivery()
   while True:
    with db() as c:
     rows=c.execute('SELECT * FROM outbox WHERE NOT published ORDER BY created_at FOR UPDATE SKIP LOCKED LIMIT 50').fetchall()
     for row in rows:
      body=json.dumps({'id':str(row['id']),'type':row['type'],'payload':row['payload'],'correlation':row['correlation'],'created_at':row['created_at'].isoformat()})
      ch.basic_publish(exchange='events',routing_key='',body=body,properties=pika.BasicProperties(delivery_mode=2,content_type='application/json'),mandatory=True)
      c.execute('UPDATE outbox SET published=true WHERE id=%s',(row['id'],))
    if not rows: time.sleep(.1)
  except Exception: logging.exception('publisher'); time.sleep(2)
def handle(q,e):
 typ=e['type']; p=e['payload']; corr=e['correlation']
 if q=='payment' and typ=='PaymentRequested':
  # Mock provider: stable outcome by order ID; duplicate delivery repeats the same signed result.
  time.sleep(float(os.getenv('PAYMENT_DELAY','0.2')))
  status='FAILED' if int(uuid.UUID(p['order_id']))%100 < int(os.getenv('FAIL_PERCENT','5')) else 'SUCCEEDED'
  body=json.dumps({'order_id':p['order_id'],'status':status},separators=(',',':')).encode(); t=str(int(time.time())); sig=hmac.new(os.environ['WEBHOOK_SECRET'].encode(),t.encode()+b'.'+body,hashlib.sha256).hexdigest()
  httpx.post(os.environ['WEBHOOK_URL'],content=body,headers={'Content-Type':'application/json','X-Signature':f't={t},v1={sig}','X-Correlation-ID':corr},timeout=10).raise_for_status(); return
 with db() as c:
  fresh=c.execute('INSERT INTO inbox VALUES (%s,%s) ON CONFLICT DO NOTHING RETURNING event_id',(q,e['id'])).fetchone()
  if not fresh: return
  if q=='catalog' and typ=='StockChanged':
   c.execute('INSERT INTO catalog VALUES (%s,%s,%s,%s) ON CONFLICT(store_id,product_id) DO UPDATE SET available=EXCLUDED.available,version=EXCLUDED.version WHERE catalog.version<EXCLUDED.version',(p['store_id'],p['product_id'],p['available'],p['version']))
   # Cache invalidation is retried even if the DB commit succeeds before ACK.
  if q=='notification' and typ=='OrderFinalized':
   c.execute('INSERT INTO notifications VALUES (%s,%s) ON CONFLICT DO NOTHING',(p['order_id'],p['status']))
  if q=='payment' and typ=='RefundRequested':
   c.execute("UPDATE payments SET status='REFUNDED' WHERE order_id=%s",(p['order_id'],))
 if q=='catalog' and typ=='StockChanged': r.delete('catalog:'+p['store_id'])
 if q=='notification' and typ=='OrderFinalized': log('notification',correlation=corr,**p)
def consume(q):
 while True:
  try:
   conn=connect(); ch=conn.channel(); topology(ch); ch.basic_qos(prefetch_count=1)
   for method,props,body in ch.consume(q,inactivity_timeout=1):
    if method is None: continue
    try:
     e=json.loads(body); handle(q,e)
     # Ensure invalidation also happens on redelivery after inbox commit.
     if q=='catalog' and e['type']=='StockChanged': r.delete('catalog:'+e['payload']['store_id'])
     ch.basic_ack(method.delivery_tag)
    except Exception:
     logging.exception('consumer '+q); time.sleep(1); ch.basic_nack(method.delivery_tag,requeue=True)
  except Exception: logging.exception('connection '+q); time.sleep(2)
if __name__=='__main__':
 for f,args in [(expire,()),(publish,())]+[(consume,(q,)) for q in ['catalog','payment','notification']]: threading.Thread(target=f,args=args,daemon=True).start()
 while True: time.sleep(60)
