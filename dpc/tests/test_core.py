import math
from pathlib import Path
from dpc.compute import integrate,params,segment,sum_modes
from dpc.reference import batch_report,batch_panel
from dpc.tasks import calculate
from dpc.tools.generate import generate

def test_chunks():
    chunks=params(n=10003,workers=4);assert chunks[0][3]==0 and chunks[-1][4]==10003
    assert all(a[4]==b[3] for a,b in zip(chunks,chunks[1:]))

def test_integrals():
    for method in ('midpoint','trapezoid','simpson'):
        for p in (1,2,4):
            r=integrate(n=12000,workers=p,method=method);assert r['error']<1e-6

def test_sums():
    r=sum_modes();assert abs(r['unsafe']-r['reference'])>1
    assert abs(r['locked']-r['reference'])<1e-6 and abs(r['local']-r['reference'])<1e-6

def test_reference(tmp_path):
    generate(tmp_path,n=200,seed=14);r=batch_report(tmp_path);assert sum(x['rides'] for x in r)==200
    p=batch_panel(tmp_path);assert len(p)==4 and sum(x['samples'] for x in p)==12
    assert all(x['avg_speed_kmh']==x['speed_sum']/x['samples'] for x in p)

def test_geo():
    fare,eta=calculate({'pickup':'Kyiv station'});assert fare==5000 and 100<=eta<=500
