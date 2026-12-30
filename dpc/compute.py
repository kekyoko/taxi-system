"""C14: integral v(t)=v0+amplitude*sin(omega*t); t in hours, result km."""
import math, time, statistics, multiprocessing as mp
from concurrent.futures import ProcessPoolExecutor

def segment(args):
    a,b,n,lo,hi,v0,amp,omega,method=args
    h=(b-a)/n
    def v(t): return v0+amp*math.sin(omega*t)
    if method=='midpoint':
        return math.fsum(v(a+(i+.5)*h) for i in range(lo,hi))*h
    if method=='trapezoid':
        return math.fsum((v(a+i*h)+v(a+(i+1)*h))/2 for i in range(lo,hi))*h
    return math.fsum((v(a+i*h)+4*v(a+(i+.5)*h)+v(a+(i+1)*h))/6 for i in range(lo,hi))*h

def params(a=0,b=1,n=100000,workers=1,v0=40,amplitude=10,omega=2,method='midpoint'):
    if not (0<=a<b<=24 and 1<=workers<=16 and workers<=n<=50_000_000 and method in ('midpoint','trapezoid','simpson') and 0<=v0<=300 and 0<=amplitude<=v0 and 0<omega<=100):
        raise ValueError('Invalid integration parameters')
    return [(a,b,n,j*n//workers,(j+1)*n//workers,v0,amplitude,omega,method) for j in range(workers)]

def integrate(a=0,b=1,n=100000,workers=1,v0=40,amplitude=10,omega=2,method='midpoint',order=None):
    chunks=params(a,b,n,workers,v0,amplitude,omega,method)
    start=time.perf_counter()
    # spawn is portable and avoids fork from multithreaded API.
    with ProcessPoolExecutor(max_workers=workers,mp_context=mp.get_context('spawn')) as pool:
        value=math.fsum(pool.map(segment,chunks))
    elapsed=time.perf_counter()-start
    ref=v0*(b-a)+amplitude/omega*(math.cos(omega*a)-math.cos(omega*b))
    return dict(value=value,reference=ref,error=abs(value-ref),duration_s=elapsed,workers=workers,n=n,method=method,order={'midpoint':2,'trapezoid':2,'simpson':4}[method])

def shared_worker(chunk, total, barrier, locked):
    part=segment(chunk)
    if locked:
        with total.get_lock(): total.value+=part
    else:
        old=total.value
        barrier.wait(timeout=30)
        total.value=old+part

def sum_modes(n=12000,workers=4):
    chunks=params(n=n,workers=workers)
    ctx=mp.get_context('spawn'); out={}
    for locked in (False,True):
        total=ctx.Value('d',0,lock=locked); barrier=ctx.Barrier(workers)
        ps=[ctx.Process(target=shared_worker,args=(chunk,total,barrier,locked)) for chunk in chunks]
        for p in ps:p.start()
        for p in ps:
            p.join(40)
            if p.is_alive():p.terminate();p.join();raise RuntimeError('sum experiment timed out')
            if p.exitcode:raise RuntimeError('sum worker failed')
        out['locked' if locked else 'unsafe']=total.value
    out['local']=math.fsum(map(segment,chunks));out['reference']=40+5*(1-math.cos(2))
    return out
