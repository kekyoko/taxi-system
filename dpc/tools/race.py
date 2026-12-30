"""Controlled unsafe/safe comparison, isolated experiment tables only."""
import uuid,threading,json
from concurrent.futures import ThreadPoolExecutor
from dpc.db import connect,init

def run(safe):
    with connect() as c:
        c.execute('DELETE FROM dpc_race_assignments');c.execute('DELETE FROM dpc_race_cars');c.execute('INSERT INTO dpc_race_cars VALUES (1,true)')
    barrier=threading.Barrier(2)
    def worker(_):
        with connect() as c:
            row=c.execute('SELECT id FROM dpc_race_cars WHERE free'+(' FOR UPDATE' if safe else '')).fetchone()
            if not safe:barrier.wait(timeout=10)
            if row:
                c.execute('INSERT INTO dpc_race_assignments VALUES (%s,%s)',(str(uuid.uuid4()),row['id']))
                c.execute('UPDATE dpc_race_cars SET free=false WHERE id=%s',(row['id'],))
    with ThreadPoolExecutor(2) as pool:list(pool.map(worker,range(2)))
    with connect() as c:count=c.execute('SELECT count(*) AS n FROM dpc_race_assignments').fetchone()['n']
    return {'mode':'locked' if safe else 'unsafe','assignments':count,'invariant_ok':count<=1}
if __name__=='__main__':
    init();result=[run(False),run(True)];print(json.dumps(result,indent=2));assert result[0]['assignments']==2 and result[1]['assignments']==1;print('PASS race demonstration')
