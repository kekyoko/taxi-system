import argparse,re,uuid
from dpc.db import connect,init

def prepare(district,n):
    if not re.fullmatch(r'dpc-test-[a-f0-9]{8,32}',district):raise ValueError('Only fresh dpc-test-* districts are allowed')
    with connect() as c:
        if c.execute('SELECT 1 FROM drivers WHERE district=%s',(district,)).fetchone():raise RuntimeError('Test district already exists; choose a new ID')
        for i in range(n):c.execute("INSERT INTO drivers(id,district,status) VALUES (%s,%s,'online')",(f'{district}-{i+1}',district))
    return district
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('district',nargs='?',default='dpc-test-'+uuid.uuid4().hex[:12]);p.add_argument('--cars',type=int,default=5);a=p.parse_args();init();print('prepared',prepare(a.district,a.cars),a.cars,'cars')
