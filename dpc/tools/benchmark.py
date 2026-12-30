"""Three cold timings per worker count, profile one segment and compare warm pool."""
import argparse,statistics,time,os,json,cProfile,pstats,io,math,multiprocessing as mp
from concurrent.futures import ProcessPoolExecutor
from dpc.compute import integrate,params,segment,sum_modes

def run(n,trials):
    rows=[]
    for p in (1,2,4):
        runs=[integrate(n=n,workers=p) for _ in range(trials)]
        times=[r['duration_s'] for r in runs];median=statistics.median(times)
        rows.append({'workers':p,'times_s':times,'median_s':median,'spread_s':max(times)-min(times),'value':runs[-1]['value'],'reference':runs[-1]['reference'],'max_error':max(r['error'] for r in runs)})
    for r in rows:
        r['speedup']=rows[0]['median_s']/r['median_s'];r['efficiency']=r['speedup']/r['workers']
    profiler=cProfile.Profile();profiler.enable();segment(params(n=min(n,500000),workers=1)[0]);profiler.disable()
    out=io.StringIO();pstats.Stats(profiler,stream=out).sort_stats('cumulative').print_stats(8)
    # Hypothesis: pool startup/IPC overhead partly limits speedup. Compare same integration
    # with 4 workers and a persistent, pre-warmed pool, excluding startup from the second metric.
    chunks=params(n=n,workers=4);warm=[]
    with ProcessPoolExecutor(max_workers=4,mp_context=mp.get_context('spawn')) as pool:
        list(pool.map(segment,params(n=40000,workers=4)))
        for _ in range(trials):
            t=time.perf_counter();v=math.fsum(pool.map(segment,chunks));warm.append(time.perf_counter()-t)
            assert abs(v-rows[-1]['reference'])<1e-6
    try:
        import psutil
        physical=psutil.cpu_count(logical=False)
    except ImportError:physical=None
    modes=sum_modes();tol=1e-6
    passed=all(r['max_error']<tol for r in rows) and abs(modes['unsafe']-modes['reference'])>tol and abs(modes['locked']-modes['reference'])<tol and abs(modes['local']-modes['reference'])<tol
    result={'n':n,'trials':trials,'logical_cpus':os.cpu_count(),'physical_cpus_visible':physical,'cold_rows':rows,'profile_sample':out.getvalue(),'warm_pool_4_times_s':warm,'warm_pool_4_median_s':statistics.median(warm),'sum_modes':modes,'single_worker_at_least_1s':rows[0]['median_s']>=1,'numerics_pass':passed,'note':'Cold time includes pool launch, IPC and teardown; warm time excludes launch. Profile is a separate sample, not included in timings.'}
    print(json.dumps(result,indent=2));return passed
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--n',type=int,default=12000000);p.add_argument('--trials',type=int,default=3);a=p.parse_args();raise SystemExit(0 if run(a.n,a.trials) else 1)
