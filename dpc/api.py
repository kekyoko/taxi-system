"""Separate DPC API. Original Web routes and data are not overwritten."""
import os, time, queue, threading, hashlib, json, uuid, hmac
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal
from datetime import timezone, datetime
import requests
from fastapi import FastAPI, Depends, Header, HTTPException, Response
from fastapi.responses import JSONResponse
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from pydantic import BaseModel, Field
from dpc import db
from dpc.compute import integrate
from dpc.tasks import calculate, ray_work

CAPACITY=int(os.getenv('QUEUE_CAPACITY','8')); WORKERS=int(os.getenv('WORKERS','4'))
LIMIT=int(os.getenv('IN_FLIGHT_LIMIT','2'))
if min(CAPACITY,WORKERS,LIMIT)<1: raise RuntimeError('Queue/pool limits must be positive')
TOKEN=os.getenv('DPC_TOKEN','taxi-dpc-lab-token')
API_URL=os.getenv('INTERNAL_API_URL','http://api:8000')
DATA=Path(os.getenv('DATA_DIR','/data'))
Q=queue.Queue(CAPACITY); gate=threading.Lock(); counts=threading.Lock()
ray_gate=threading.Semaphore(LIMIT); accepting=False; active=0; overload=0; ray_active=0
ray_lock=threading.Lock(); remote_task=None
report_lock=threading.Lock()
security=HTTPBearer(auto_error=False)

def auth(credentials:HTTPAuthorizationCredentials|None=Depends(security)):
    if not credentials or not hmac.compare_digest(credentials.credentials,TOKEN):
        raise HTTPException(401,'Bearer token required',headers={'WWW-Authenticate':'Bearer'})

def now_ns(): return time.monotonic_ns()

def load_remote():
    global remote_task
    import ray
    with ray_lock:
        if remote_task is None:
            ray.init(address=os.getenv('RAY_ADDRESS','ray-head:6379'),ignore_reinit_error=True,log_to_driver=True)
            remote_task=ray.remote(max_retries=3,retry_exceptions=False,num_cpus=1)(ray_work)
    return ray,remote_task

def worker():
    global active,ray_active
    while True:
        body=Q.get()
        if body is None: Q.task_done(); return
        try:
            with counts: active+=1
            with db.connect() as c:
                c.execute("UPDATE dpc_requests SET status='processing',started_ns=%s WHERE id=%s",(now_ns(),body['id']))
            if body['mode']=='ray':
                with ray_gate:
                    with counts: ray_active+=1
                    try:
                        ray,task=load_remote(); result=ray.get(task.remote(body,API_URL,TOKEN),timeout=120)
                    finally:
                        with counts: ray_active-=1
            else:
                fare,eta=calculate(body)
                with db.connect() as c: result=db.apply_effect(c,body['id'],body['ride_id'],body['district'],body['pickup'],fare,eta)
            with db.connect() as c:
                c.execute('UPDATE dpc_requests SET status=%s,result=%s,ended_ns=%s WHERE id=%s',(result['status'],db.Jsonb(result),now_ns(),body['id']))
        except Exception as exc:
            print('worker error',repr(exc),flush=True)
            try:
                with db.connect() as c:
                    # If the receiver committed but acknowledgement was lost, use its decision.
                    old=c.execute('SELECT decision FROM dpc_effects WHERE ride_id=%s',(body['ride_id'],)).fetchone()
                    result=old['decision'] if old else {'status':'failed','error':str(exc)[:300]}
                    c.execute('UPDATE dpc_requests SET status=%s,result=%s,ended_ns=%s WHERE id=%s',(result['status'],db.Jsonb(result),now_ns(),body['id']))
            except Exception as e: print('cannot persist failure',repr(e),flush=True)
        finally:
            with counts: active-=1
            Q.task_done()

@asynccontextmanager
async def lifespan(app):
    global accepting
    db.init()
    # This memory queue is not durable; recover committed decisions, mark others failed.
    with db.connect() as c:
        c.execute("""UPDATE dpc_requests r SET status=e.decision->>'status',result=e.decision,ended_ns=NULL
                     FROM dpc_effects e WHERE r.ride_id=e.ride_id AND r.status IN ('queued','processing')""")
        c.execute("UPDATE dpc_requests SET status='failed',result=%s WHERE status IN ('queued','processing')",(db.Jsonb({"error":"API restarted; in-memory queue lost"}),))
        c.execute("UPDATE dpc_reports SET status='failed',error='API restarted' WHERE status='running'")
    threads=[threading.Thread(target=worker,name=f'handler-{i}',daemon=True) for i in range(WORKERS)]
    for t in threads:t.start()
    accepting=True
    yield
    accepting=False
    # Uvicorn stops accepting new HTTP connections on SIGTERM. A Ray receiver may
    # no longer be reachable during shutdown, so graceful drain is only claimed in local mode.
    Q.join()
    for t in threads:Q.put(None)
    for t in threads:t.join()

app=FastAPI(title='C14 Taxi DPC',version='0.1.0',lifespan=lifespan)

class RideRequest(BaseModel):
    ride_id:str=Field(min_length=1,max_length=100)
    district:str=Field(min_length=1,max_length=64)
    pickup:str=Field(min_length=1,max_length=200)
    mode:Literal['local','ray']='local'
    model_config={'extra':'forbid'}

class Effect(RideRequest):
    id:str
    fare_minor:int=Field(ge=0)
    eta_ms:int=Field(ge=0)

class ComputeRequest(BaseModel):
    a:float=0; b:float=1; n:int=Field(default=100000,ge=1,le=50_000_000)
    workers:int=Field(default=1,ge=1,le=16)
    method:Literal['midpoint','trapezoid','simpson']='midpoint'
    order:int|None=None
    v0:float=40; amplitude:float=10; omega:float=2
    model_config={'extra':'forbid'}

class Registration(BaseModel):
    owner:str; generation:int=Field(gt=0)

class Assignment(Registration):
    ride_id:str=Field(min_length=1,max_length=100)
    district:str=Field(min_length=1,max_length=64)
    pickup:str=Field(min_length=1,max_length=200)

class Fault(BaseModel): ride_id:str
class Attempt(Fault): worker_pid:int

@app.get('/health')
async def health(): return {'status':'ok','accepting':accepting}

@app.get('/metrics',dependencies=[Depends(auth)])
def metrics():
    with counts:
        return {'queue_length':Q.qsize(),'queue_capacity':CAPACITY,'workers':WORKERS,'processing':active,'rejected_overload':overload,'in_flight':ray_active,'in_flight_limit':LIMIT}

@app.post('/v1/ride-requests',status_code=202,dependencies=[Depends(auth)],openapi_extra={'x-course':'submit'},responses={429:{'description':'Queue full; Retry-After'},409:{'description':'Key or ride conflict'},503:{'description':'Draining'}})
def submit(body:RideRequest,response:Response,idempotency_key:str|None=Header(default=None,max_length=200)):
    global overload
    received=now_ns(); payload=body.model_dump(); digest=hashlib.sha256(json.dumps(payload,sort_keys=True).encode()).hexdigest()
    with gate:
        if not accepting:raise HTTPException(503,'Draining')
        with db.connect() as c:
            if idempotency_key:
                old=c.execute('SELECT * FROM dpc_requests WHERE idem_key=%s',(idempotency_key,)).fetchone()
                if old:
                    if old['body_hash']!=digest:raise HTTPException(409,'Idempotency key body conflict')
                    response.headers['Location']='/v1/ride-requests/'+old['id']; return {'id':old['id'],'ride_id':old['ride_id'],'status':old['status']}
            if c.execute('SELECT 1 FROM dpc_requests WHERE ride_id=%s',(body.ride_id,)).fetchone():raise HTTPException(409,'Ride already submitted')
            if Q.full():
                with counts:overload+=1
                raise HTTPException(429,'Queue full',headers={'Retry-After':'1'})
            rid=str(uuid.uuid4())
            c.execute("INSERT INTO dpc_requests(id,ride_id,district,pickup,mode,body_hash,idem_key,status,received_ns) VALUES (%s,%s,%s,%s,%s,%s,%s,'queued',%s)",(rid,body.ride_id,body.district,body.pickup,body.mode,digest,idempotency_key,received))
        # Commit before a worker can take the request. Only producer holds gate.
        Q.put_nowait({**payload,'id':rid})
    response.headers['Location']='/v1/ride-requests/'+rid
    return {'id':rid,'ride_id':body.ride_id,'status':'queued'}

@app.get('/v1/ride-requests/{id}',dependencies=[Depends(auth)],openapi_extra={'x-course':'request_status'})
def get_request(id:str):
    with db.connect() as c:
        r=c.execute('SELECT * FROM dpc_requests WHERE id=%s FOR UPDATE',(id,)).fetchone()
        if not r:raise HTTPException(404,'Unknown request')
        if r['ended_ns'] is not None and r['delivered_ns'] is None:
            r['delivered_ns']=now_ns();c.execute('UPDATE dpc_requests SET delivered_ns=%s WHERE id=%s',(r['delivered_ns'],id))
    fields=('id','ride_id','district','pickup','mode','status','result','received_ns','started_ns','ended_ns','delivered_ns')
    out={k:r[k] for k in fields}
    for key,x,y in [('queue_ms','received_ns','started_ns'),('processing_ms','started_ns','ended_ns'),('delivery_wait_ms','ended_ns','delivered_ns')]:
        out[key]=(r[y]-r[x])/1e6 if r[x] is not None and r[y] is not None else None
    return out

@app.get('/v1/district-cars/{id}',dependencies=[Depends(auth)],openapi_extra={'x-course':'resource'})
def cars(id:str):
    with db.connect() as c:
        rows=c.execute('SELECT id,status,version FROM drivers WHERE district=%s ORDER BY id',(id,)).fetchall()
    if not rows:raise HTTPException(404,'Unknown district')
    return {'district':id,'free':sum(r['status']=='online' for r in rows),'cars':rows}

@app.get('/v1/effects/{ride_id}',dependencies=[Depends(auth)])
def effects(ride_id:str):
    with db.connect() as c:
        rows=c.execute('SELECT * FROM dpc_effects WHERE ride_id=%s',(ride_id,)).fetchall()
        faults=c.execute('SELECT * FROM dpc_fault_hits WHERE ride_id=%s ORDER BY id',(ride_id,)).fetchall()
        attempts=c.execute('SELECT * FROM dpc_task_attempts WHERE ride_id=%s ORDER BY id',(ride_id,)).fetchall()
    return {'count':len(rows),'items':rows,'fault_hits':faults,'attempts':attempts}

@app.post('/internal/effect',dependencies=[Depends(auth)])
def effect(body:Effect):
    with db.connect() as c:
        req=c.execute('SELECT * FROM dpc_requests WHERE id=%s',(body.id,)).fetchone()
        if not req or any(req[k]!=getattr(body,k) for k in ('ride_id','district','pickup','mode')):
            raise HTTPException(409,'Effect does not match a submitted request')
        return db.apply_effect(c,body.id,body.ride_id,body.district,body.pickup,body.fare_minor,body.eta_ms)

@app.post('/internal/attempt',dependencies=[Depends(auth)])
def record_attempt(body:Attempt):
    with db.connect() as c:c.execute('INSERT INTO dpc_task_attempts(ride_id,worker_pid) VALUES (%s,%s)',(body.ride_id,body.worker_pid))
    return {'ok':True}

@app.post('/internal/fault',dependencies=[Depends(auth)])
def record_fault(body:Fault):
    with db.connect() as c:c.execute("INSERT INTO dpc_fault_hits(name,ride_id) VALUES ('after_effect_before_ack',%s)",(body.ride_id,))
    return {'ok':True}

@app.post('/v1/compute',dependencies=[Depends(auth)])
def compute(body:ComputeRequest):
    try:
        if body.order is not None and body.order!={'midpoint':2,'trapezoid':2,'simpson':4}[body.method]:raise ValueError('order does not match method')
        return integrate(**body.model_dump())
    except ValueError as exc:raise HTTPException(422,str(exc))

@app.get('/v1/histogram',dependencies=[Depends(auth)])
def histogram():
    with db.connect() as c:
        r=c.execute("SELECT (decision->>'eta_ms')::int/60000 AS minutes,count(*) AS count FROM dpc_effects WHERE decision->>'status'='done' GROUP BY 1 ORDER BY 1").fetchall()
    return r  # simple histogram; parallel extension not claimed

@app.post('/v1/reports/main/refresh',status_code=202,dependencies=[Depends(auth)])
def refresh():
    with report_lock:
        with db.connect() as c:
            r=c.execute("SELECT status FROM dpc_reports WHERE name='main'").fetchone()
            if r and r['status']=='running':return {'status':'running'}
            c.execute("INSERT INTO dpc_reports(name,status) VALUES ('main','running') ON CONFLICT(name) DO UPDATE SET status='running',error=NULL,updated_at=now()")
        threading.Thread(target=run_report,daemon=True).start()
    return {'status':'running'}

def run_report():
    try:
        r=requests.post(os.getenv('SPARK_RUNNER_URL','http://spark-runner:8090')+'/run',timeout=600,headers={'Authorization':'Bearer '+TOKEN});r.raise_for_status()
        data=r.json()
        with db.connect() as c:c.execute("UPDATE dpc_reports SET status='done',result=%s,error=NULL,updated_at=now() WHERE name='main'",(db.Jsonb(data),))
    except Exception as e:
        with db.connect() as c:c.execute("UPDATE dpc_reports SET status='failed',error=%s,updated_at=now() WHERE name='main'",(str(e)[:800],))

@app.get('/v1/reports/main',dependencies=[Depends(auth)])
def report():
    with db.connect() as c:r=c.execute("SELECT * FROM dpc_reports WHERE name='main'").fetchone()
    return r or {'status':'idle','result':None}

@app.get('/v1/reports/main/reference',dependencies=[Depends(auth)])
def report_reference():
    from dpc.reference import batch_report
    return batch_report(DATA)

@app.get('/v1/panel',dependencies=[Depends(auth)])
def panel(run:str|None=None):
    from dpc.reference import panel_row
    with db.connect() as c:
        if run is None:
            latest=c.execute('SELECT run_id FROM dpc_panel_runs ORDER BY started_at DESC LIMIT 1').fetchone()
            run=latest['run_id'] if latest else 'gps'
        rows=c.execute('SELECT * FROM dpc_panel WHERE run_id=%s ORDER BY district,window_start',(run,)).fetchall()
    return [panel_row(r['district'],r['window_start'],r['window_end'],r['samples'],r['speed_sum']) for r in rows]

@app.get('/v1/panel/batch',dependencies=[Depends(auth)])
def panel_reference():
    from dpc.reference import batch_panel
    return batch_panel(DATA,int(os.getenv('WATERMARK_SECONDS','30')))

@app.get('/v1/coordinator',dependencies=[Depends(auth)])
def coordinator():
    with db.connect() as c:r=c.execute('SELECT * FROM dpc_generations WHERE role=%s',(db.ROLE,)).fetchone()
    return r or {'owner':None,'generation':None,'role':db.ROLE}

@app.post('/internal/register',dependencies=[Depends(auth)])
def register(body:Registration):
    if not db.register_generation(body.owner,body.generation):raise HTTPException(409,'Stale generation')
    return {'accepted':True}

@app.post('/v1/coordinator/assign',dependencies=[Depends(auth)])
def assign(body:Assignment):
    allowed,result=db.fenced_assign(body.owner,body.generation,body.ride_id,body.district,body.pickup)
    if not allowed:return JSONResponse(status_code=409,content=result)
    return result

@app.get('/v1/history',dependencies=[Depends(auth)])
def history():
    with db.connect() as c:return c.execute('SELECT * FROM dpc_history ORDER BY id').fetchall()
