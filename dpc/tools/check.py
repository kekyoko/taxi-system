"""External checks; run from repo root on Windows/Linux with Python and Docker Compose.
Each experiment emits actual data, never prerecorded PASS. Defaults to the isolated DPC stack.
"""
import argparse,os,time,uuid,json,subprocess,statistics,threading,sys,math
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import requests

ROOT=Path(__file__).resolve().parents[2]
BASE=os.getenv('DPC_BASE_URL','http://127.0.0.1:8095'); TOKEN=os.getenv('DPC_TOKEN','taxi-dpc-lab-token')
HEAD={'Authorization':'Bearer '+TOKEN}; DC=['docker','compose','-f','compose.dpc.yaml']

def dc(*args):return subprocess.run(DC+list(args),cwd=ROOT,check=True,text=True)
def req(method,path,expected=200,**kwargs):
    headers={**HEAD,**kwargs.pop('headers',{})};r=requests.request(method,BASE+path,headers=headers,timeout=kwargs.pop('timeout',30),**kwargs)
    if expected is not None and r.status_code not in ([expected] if isinstance(expected,int) else expected):raise RuntimeError(f'{method} {path}: {r.status_code} {r.text[:600]}')
    return r

def get(path):return req('GET',path).json()
def post(path,body,expected=200,**kwargs):return req('POST',path,expected,json=body,**kwargs).json()
def wait_for(fn,timeout=180,interval=.5):
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        v=fn()
        if v is not None and v is not False:return v
        time.sleep(interval)
    raise TimeoutError('Timed out waiting for expected state')
def new_district(n=5):
    d='dpc-test-'+uuid.uuid4().hex[:12];dc('exec','-T','api','python','-m','dpc.tools.prepare',d,'--cars',str(n));return d

def make_body(d,mode='local'):
    return {'ride_id':str(uuid.uuid4()),'district':d,'pickup':'Dispatcher load sample 131','mode':mode}
def submit(body):
    r=req('POST','/v1/ride-requests',(202,429),json=body,headers={'Idempotency-Key':body['ride_id']})
    return r.status_code,r.json(),r.headers.get('Retry-After')
def final(id):
    def poll():
        s=get('/v1/ride-requests/'+id)
        return s if s['status'] in ('done','rejected','failed') else None
    return wait_for(poll,timeout=180)

def lab1():
    d=new_district();m=get('/metrics');n=max(48,4*(m['workers']+m['queue_capacity']));lat=[];stop=threading.Event();health_errors=[]
    def probe():
        while not stop.is_set():
            t=time.perf_counter()
            try:req('GET','/health');lat.append((time.perf_counter()-t)*1000)
            except Exception as e:health_errors.append(str(e))
            stop.wait(.015)
    thread=threading.Thread(target=probe);thread.start();start=time.perf_counter()
    try:
        with ThreadPoolExecutor(max_workers=min(n,64)) as pool:replies=list(pool.map(lambda _:submit(make_body(d)),range(n)))
        ids=[r[1]['id'] for r in replies if r[0]==202]
        with ThreadPoolExecutor(max_workers=8) as pool:finished=list(pool.map(final,ids))
    finally:stop.set();thread.join()
    assigned=[r['result']['driver_id'] for r in finished if r['status']=='done']; codes={str(s):sum(r[0]==s for r in replies) for s in (202,429)}
    p95=sorted(lat)[max(0,math.ceil(.95*len(lat))-1)] if lat else None
    results={'requests':n,'http_statuses':codes,'workers':m['workers'],'queue_capacity':m['queue_capacity'],'duration_s':time.perf_counter()-start,'health_samples':len(lat),'health_p95_ms':p95,'health_errors':health_errors,'assigned':assigned,'final_statuses':{s:sum(r['status']==s for r in finished) for s in ('done','rejected','failed')},'sample_request':finished[0] if finished else None,'resource':get('/v1/district-cars/'+d)}
    print(json.dumps(results,indent=2));dc('exec','-T','api','python','-m','dpc.tools.race')
    assert codes['429']>0 and all(r[2] is not None for r in replies if r[0]==429),'No overload or Retry-After not observed'
    assert len(assigned)==5 and len(set(assigned))==5 and results['final_statuses']['failed']==0,'Resource invariant or terminal states failed'
    assert not health_errors and p95 is not None and p95<=100,'Health p95 not within required threshold'
    print('PASS LR1 core (queue, overload, health latency, pool, resource)')

def lab2(n):
    res=[post('/v1/compute',{'a':0,'b':1,'n':n,'workers':p,'method':'midpoint','order':2},timeout=180) for p in (1,2,4)]
    print(json.dumps(res,indent=2));assert all(r['error']<1e-6 for r in res)
    print('PASS LR2 API correctness; run benchmark.py separately for three timings and synchronization comparison')

def lab3():
    d=new_district(2);body=make_body(d,'ray')
    # Flag is visible to Ray worker only; launch with DPC_FAULTS=on.
    flag=ROOT/'dpc'/'faults'/'after_effect_before_ack';flag.touch()
    try:
        code,r,_=submit(body);assert code==202;f=final(r['id']);effects=get('/v1/effects/'+body['ride_id'])
        print(json.dumps({'request':f,'effects':effects,'resource':get('/v1/district-cars/'+d)},indent=2))
        assert f['status']=='done' and effects['count']==1 and len(effects['fault_hits'])==1 and len(effects['attempts'])>=2,'Ray fault/retry or effect was not demonstrated'
        assert get('/v1/district-cars/'+d)['free']==1
        print('PASS LR3 Ray retry after effect, exactly one assignment/fare record')
    finally:flag.unlink(missing_ok=True)

def lab4():
    post('/v1/reports/main/refresh',{},expected=202)
    def done():
        s=get('/v1/reports/main');return s if s['status'] in ('done','failed') else None
    r=wait_for(done,timeout=600,interval=2);ref=get('/v1/reports/main/reference')
    print(json.dumps({'spark':r,'reference':ref,'equal':r.get('result')==ref},ensure_ascii=False,indent=2));assert r['status']=='done' and r['result']==ref
    print('PASS LR4 Spark report equals independent Python reference')

def stream_run(topic,fail=False):
    dc('exec','-T','api','python','-m','dpc.tools.gps','create','--topic',topic)
    env={**os.environ,'GPS_TOPIC':topic}
    subprocess.run(DC+['up','-d','--force-recreate','--no-deps','stream'],cwd=ROOT,env=env,check=True)
    # The first six samples arrive before any watermark sentinel. Verify that at
    # least one microbatch committed on disk before killing the driver.
    if fail:
        dc('exec','-T','api','python','-m','dpc.tools.gps','first','--topic',topic)
        def committed():
            code="from pathlib import Path; import sys; sys.exit(0 if any(p.name.isdigit() for p in Path('/checkpoint/"+topic+"/commits').glob('*')) else 1)"
            r=subprocess.run(DC+['exec','-T','stream','python','-c',code],cwd=ROOT,capture_output=True)
            return r.returncode==0
        wait_for(committed,timeout=300,interval=3)
        print('checkpoint commit confirmed for',topic,flush=True)
        dc('kill','-s','SIGKILL','stream');dc('start','stream')
        dc('exec','-T','api','python','-m','dpc.tools.gps','second','--topic',topic)
    else:dc('exec','-T','api','python','-m','dpc.tools.gps','all','--topic',topic)
    return verify_panel(topic)

def lab5(recovery):
    suffix=uuid.uuid4().hex[:12]
    baseline=stream_run('gps-base-'+suffix)
    if recovery:
        restored=stream_run('gps-recovery-'+suffix,True)
        assert baseline==restored,'Recovery changed window results'
        print(json.dumps({'baseline':baseline,'after_recovery':restored,'equal':baseline==restored},indent=2))
        print('PASS LR5 checkpoint recovery equals uninterrupted stream and batch')
    else:print('PASS LR5 uninterrupted stream; use --recovery for full checkpoint experiment')

def verify_panel(topic=None):
    path='/v1/panel'+('?run='+topic if topic else '')
    ref=get('/v1/panel/batch')
    def same():
        v=get(path);return v if v==ref else None
    try:actual=wait_for(same,timeout=300,interval=2)
    except TimeoutError:
        print(json.dumps({'stream':get(path),'batch':ref},indent=2));raise
    print(json.dumps({'run':topic,'stream':actual,'batch':ref,'equal':actual==ref},indent=2));print('PASS finalised event-time windows equal batch reference');return actual

def lab6():
    current=wait_for(lambda:(x if (x:=get('/v1/coordinator'))['owner'] else None),timeout=60)
    owner=current['owner'];gen=current['generation'];d=new_district(2)
    body={'owner':owner,'generation':gen,'ride_id':str(uuid.uuid4()),'district':d,'pickup':'Coordinator first assignment'}
    first=post('/v1/coordinator/assign',body);assert first['status']=='done'
    # Stop elected owner and measure time from completed stop to registration of new owner.
    dc('stop',owner);start=time.perf_counter()
    try:
        nxt=wait_for(lambda:(x if (x:=get('/v1/coordinator'))['owner']!=owner and x['generation']>gen else None),timeout=40,interval=.2)
        elapsed=time.perf_counter()-start
        stale={**body,'ride_id':str(uuid.uuid4()),'pickup':'Stale replay'};bad=req('POST','/v1/coordinator/assign',409,json=stale).json()
        future={**stale,'generation':nxt['generation']+1000,'owner':nxt['owner'],'ride_id':str(uuid.uuid4())};future_result=req('POST','/v1/coordinator/assign',409,json=future).json()
        good=post('/v1/coordinator/assign',{**stale,'owner':nxt['owner'],'generation':nxt['generation'],'ride_id':str(uuid.uuid4()),'pickup':'New owner assignment'})
        assert good['status']=='done' and good['driver_id']!=first['driver_id'];hist=get('/v1/history')
        print(json.dumps({'before':current,'after':nxt,'failover_s_after_stop':elapsed,'first':first,'stale':bad,'unregistered':future_result,'new':good,'history_tail':hist[-10:]},indent=2))
        print('PASS LR6 lease failover and resource-side rejection of stale/unregistered generations')
    finally:dc('start',owner)

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--lab',choices=['1','2','3','4','5','6','all'],required=True);p.add_argument('--n',type=int,default=1000000);p.add_argument('--recovery',action='store_true');p.add_argument('--verify-only',action='store_true');args=p.parse_args()
    funcs={'1':lab1,'2':lambda:lab2(args.n),'3':lab3,'4':lab4,'5':verify_panel if args.verify_only else lambda:lab5(args.recovery or args.lab=='all'),'6':lab6}
    labs=list(funcs) if args.lab=='all' else [args.lab];failures=[]
    for k in labs:
        print('\n=== LR'+k+' ===',flush=True)
        try:funcs[k]()
        except Exception as exc:print('FAIL LR'+k,repr(exc),flush=True);failures.append(k)
    print('Summary:',len(labs)-len(failures),'passed;',len(failures),'failed',failures);raise SystemExit(bool(failures))
