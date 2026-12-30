"""Deterministic small correctness fixtures, optional larger batch input."""
import argparse,random,json
from pathlib import Path
from datetime import datetime,timedelta,timezone

def write(path,items):
    with path.open('w',encoding='utf-8') as f:
        for item in items:f.write(json.dumps(item,ensure_ascii=False)+'\n')

def stamp(t):return t.isoformat(timespec='milliseconds').replace('+00:00','Z')

def generate(root,n=200,seed=14):
    root.mkdir(parents=True,exist_ok=True); rng=random.Random(seed)
    districts=['station','airport','central','north']; names=['Вокзал','Аеропорт','Центр','Північ']
    write(root/'districts.jsonl',[dict(district=d,name=name) for d,name in zip(districts,names)])
    base=datetime(2026,1,1,tzinfo=timezone.utc)
    def hist():
        for i in range(n):
            district=rng.choice(districts[:2]) if rng.random()<.45 else rng.choice(districts[2:])
            km=rng.randint(1,25)
            yield dict(ride_id=f'h-{i}',district=district,start=stamp(base+timedelta(minutes=rng.randrange(180))),km=km,amount_minor=2000+800*km)
    write(root/'history.jsonl',hist())
    events=[]
    for i in range(12):
        events.append(dict(event_id=f'gps-{i}',car_id=f'car-{i%4}',district=('central','north')[i%2],speed_kmh=20+i*3,event_time=stamp(base+timedelta(seconds=i*10))))
    # The sentinel advances watermark, its own group is excluded from results.
    for j,seconds in enumerate((240,300,360)):
        events.append(dict(event_id=f'watermark-{j}',car_id='control',district='__watermark__',speed_kmh=0,event_time=stamp(base+timedelta(seconds=seconds))))
    write(root/'gps.jsonl',events)

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--data',type=Path,default=Path('/data'));p.add_argument('--n',type=int,default=200);p.add_argument('--seed',type=int,default=14);a=p.parse_args();generate(a.data,a.n,a.seed)
