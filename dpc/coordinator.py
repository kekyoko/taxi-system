"""etcd v3 lease + CAS election, resource-side fencing by etcd transaction revision."""
import base64,os,time,json,requests
ETCD=os.getenv('ETCD_URL','http://etcd:2379');API=os.getenv('INTERNAL_API_URL','http://api:8000')
OWNER=os.getenv('COORDINATOR_ID','coordinator-a');TOKEN=os.getenv('DPC_TOKEN','taxi-dpc-lab-token');TTL=5
KEY=base64.b64encode(b'/c14/dispatcher').decode();VALUE=base64.b64encode(OWNER.encode()).decode()

def post(path,body,timeout=3):
    r=requests.post(ETCD+path,json=body,timeout=timeout);r.raise_for_status();return r.json()

def renew(lease):
    # grpc-gateway keepalive is a streaming response. Read one acknowledgement only.
    with requests.post(ETCD+'/v3/lease/keepalive',json={'ID':lease},stream=True,timeout=3) as r:
        r.raise_for_status()
        line=next((line for line in r.iter_lines(chunk_size=1) if line),None)
        return bool(line and int(json.loads(line).get('result',{}).get('TTL',0))>0)

def elect():
    lease=post('/v3/lease/grant',{'TTL':str(TTL)})['ID']
    txn=post('/v3/kv/txn',{'compare':[{'key':KEY,'target':'VERSION','result':'EQUAL','version':'0'}],
             'success':[{'request_put':{'key':KEY,'value':VALUE,'lease':lease}}],'failure':[]})
    if not txn.get('succeeded'):
        post('/v3/lease/revoke',{'ID':lease});return None,None
    generation=int(txn['header']['revision'])
    r=requests.post(API+'/internal/register',json={'owner':OWNER,'generation':generation},headers={'Authorization':'Bearer '+TOKEN},timeout=3)
    if not r.ok:
        post('/v3/lease/revoke',{'ID':lease});r.raise_for_status()
    print('role acquired',OWNER,'generation',generation,'TTL',TTL,flush=True)
    return lease,generation

def main():
    lease=None;generation=None
    while True:
        try:
            if lease is None:lease,generation=elect()
            elif not renew(lease):
                print('lease lost',OWNER,generation,flush=True);lease=None
        except Exception as e:
            print('coordination retry',OWNER,repr(e),flush=True);lease=None
        time.sleep(1)
if __name__=='__main__':main()
