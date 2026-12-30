import os
from pathlib import Path
import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

DATABASE_URL = os.getenv('DATABASE_URL', 'postgresql://taxi:taxi@localhost:55432/taxi')
ROLE = 'district-dispatcher'

def connect():
    return psycopg.connect(DATABASE_URL, row_factory=dict_row, connect_timeout=5)

def init():
    with connect() as c:
        # Serialise migration and seed when services start simultaneously.
        c.execute('SELECT pg_advisory_xact_lock(140601)')
        c.execute(Path(__file__).with_name('schema.sql').read_text())
        c.execute("INSERT INTO users(id,login,password_hash,role,district) VALUES ('u-dpc','dpc-line','disabled','user','central') ON CONFLICT(id) DO NOTHING")
        if os.getenv('DPC_SEED_DRIVERS','1') == '1':
            for i in range(1,6):
                c.execute("INSERT INTO drivers(id,district,status) VALUES (%s,'central','online') ON CONFLICT(id) DO NOTHING",(f'dpc-{i}',))
            for i,district in enumerate(('north','station','airport'),1):
                c.execute("INSERT INTO drivers(id,district,status) VALUES (%s,%s,'online') ON CONFLICT(id) DO NOTHING",(f'dpc-extra-{i}',district))

def apply_effect(c, request_id, ride_id, district, pickup, fare_minor, eta_ms):
    """Idempotent receiving transaction. Same row lock and active-state rule as Web."""
    c.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s, 1406))',(ride_id,))
    old = c.execute('SELECT decision FROM dpc_effects WHERE ride_id=%s',(ride_id,)).fetchone()
    if old:
        return old['decision']
    existing = c.execute('SELECT id FROM rides WHERE id=%s',(ride_id,)).fetchone()
    if existing:
        result = dict(status='rejected',reason='ride_id_already_used',ride_id=ride_id)
    else:
        driver = c.execute("""SELECT id FROM drivers WHERE district=%s AND status='online'
          AND NOT EXISTS (SELECT 1 FROM rides WHERE driver_id=drivers.id AND status IN ('assigned','riding'))
          ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1""",(district,)).fetchone()
        if driver is None:
            result = dict(status='rejected',reason='no_free_driver',ride_id=ride_id)
        else:
            did=driver['id']
            c.execute("""INSERT INTO rides(id,user_id,district,pickup,driver_id,status,fare_minor,accept_deadline)
              VALUES (%s,'u-dpc',%s,%s,%s,'assigned',%s,now()+interval '2 minutes')""",(ride_id,district,pickup,did,fare_minor))
            c.execute("UPDATE drivers SET status='busy',version=version+1,updated_at=now() WHERE id=%s",(did,))
            result = dict(status='done',ride_id=ride_id,driver_id=did,fare_minor=fare_minor,eta_ms=eta_ms)
    c.execute('INSERT INTO dpc_effects(ride_id,request_id,decision) VALUES (%s,%s,%s)',(ride_id,request_id,Jsonb(result)))
    return result

def register_generation(owner, generation):
    with connect() as c:
        # Protect even the first registration against concurrent insert.
        c.execute('SELECT pg_advisory_xact_lock(140602)')
        old=c.execute('SELECT * FROM dpc_generations WHERE role=%s FOR UPDATE',(ROLE,)).fetchone()
        accepted=old is None or generation>old['generation'] or (generation==old['generation'] and owner==old['owner'])
        if accepted and (old is None or generation>old['generation']):
            c.execute('INSERT INTO dpc_generations VALUES (%s,%s,%s) ON CONFLICT(role) DO UPDATE SET owner=excluded.owner,generation=excluded.generation',(ROLE,owner,generation))
            c.execute("INSERT INTO dpc_history(role,owner,generation,action,accepted) VALUES (%s,%s,%s,'register',true)",(ROLE,owner,generation))
        return accepted

def fenced_assign(owner,generation,ride_id,district,pickup):
    with connect() as c:
        c.execute('SELECT pg_advisory_xact_lock(140602)')
        current=c.execute('SELECT * FROM dpc_generations WHERE role=%s FOR UPDATE',(ROLE,)).fetchone()
        accepted=bool(current and current['owner']==owner and current['generation']==generation)
        result=apply_effect(c,'coord:'+ride_id,ride_id,district,pickup,5000,0) if accepted else {'status':'rejected','reason':'stale_or_unregistered_generation'}
        c.execute("INSERT INTO dpc_history(role,owner,generation,action,accepted,ride_id,result) VALUES (%s,%s,%s,'assign',%s,%s,%s)",(ROLE,owner,generation,accepted,ride_id,Jsonb(result)))
        return accepted,result
