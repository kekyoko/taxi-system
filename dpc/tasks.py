import os, time, hashlib
from pathlib import Path
import requests

def calculate(body):
    # deterministic slow geoservice, 100-500 ms, outside the resource lock
    eta=100+int(hashlib.sha256(body['pickup'].encode()).hexdigest()[:8],16)%401
    time.sleep(eta/1000)
    fare=max(2500,2000+800*5//2+100*10)  # default 2.5 km, 10 min, daytime standard tariff
    return fare,eta

def ray_work(body, api_url, token):
    requests.post(api_url+'/internal/attempt',json={'ride_id':body['ride_id'],'worker_pid':os.getpid()},headers={'Authorization':'Bearer '+token},timeout=20).raise_for_status()
    fare,eta=calculate(body)
    r=requests.post(api_url+'/internal/effect',json={**body,'fare_minor':fare,'eta_ms':eta},headers={'Authorization':'Bearer '+token},timeout=20)
    r.raise_for_status(); result=r.json()
    if os.getenv('FAULTS','off')=='on':
        flag=Path('/faults/after_effect_before_ack')
        try:
            flag.unlink()  # atomic one-shot claim on shared volume
        except FileNotFoundError:
            pass
        else:
            requests.post(api_url+'/internal/fault',json={'ride_id':body['ride_id']},headers={'Authorization':'Bearer '+token},timeout=10).raise_for_status()
            print('fault.hit after_effect_before_ack '+body['ride_id'],flush=True)
            os._exit(137)
    return result
