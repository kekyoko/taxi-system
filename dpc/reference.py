"""Independent Python reference, no Spark or distributed aggregation."""
from datetime import datetime, timezone, timedelta
import json

def rows(path):
    with path.open(encoding='utf-8') as f:
        for line in f:
            if line.strip():yield json.loads(line)

def timestamp(value):
    return datetime.fromisoformat(value.replace('Z','+00:00')).astimezone(timezone.utc)

def iso(t): return t.astimezone(timezone.utc).isoformat(timespec='seconds').replace('+00:00','Z')

def batch_report(data):
    names={r['district']:r['name'] for r in rows(data/'districts.jsonl')}; groups={}
    for r in rows(data/'history.jsonl'):
        if r['district'] not in names:continue
        h=iso(timestamp(r['start']).replace(minute=0,second=0,microsecond=0)); key=(r['district'],h)
        g=groups.setdefault(key,[0,0,0]);g[0]+=1;g[1]+=int(r['amount_minor']);g[2]+=int(r['km'])
    return [dict(district=d,district_name=names[d],hour=h,rides=v[0],amount_minor=v[1],km=v[2]) for (d,h),v in sorted(groups.items())]

def panel_row(d,start,end,count,total):
    if start.tzinfo is None:start=start.replace(tzinfo=timezone.utc)
    if end.tzinfo is None:end=end.replace(tzinfo=timezone.utc)
    return dict(district=d,window_start=iso(start),window_end=iso(end),samples=int(count),speed_sum=int(total),avg_speed_kmh=total/count)

def batch_panel(data,delay=30):
    events=list(rows(data/'gps.jsonl'))
    watermark=max(timestamp(e['event_time']) for e in events)-timedelta(seconds=delay)
    groups={}
    for e in events:
        t=timestamp(e['event_time']);start=t.replace(second=0,microsecond=0);end=start+timedelta(minutes=1)
        if e['district']=='__watermark__' or end>watermark:continue
        g=groups.setdefault((e['district'],start,end),[0,0]);g[0]+=1;g[1]+=int(e['speed_kmh'])
    return [panel_row(d,s,e,*v) for (d,s,e),v in sorted(groups.items())]
