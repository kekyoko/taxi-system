"""Small Spark driver HTTP adapter, only reachable on the Compose network."""
import os,subprocess,json,threading,hmac
from pathlib import Path
from fastapi import FastAPI,Header,HTTPException
app=FastAPI(title='Spark runner');lock=threading.Lock()
@app.post('/run')
def run(authorization:str|None=Header(default=None)):
    if not hmac.compare_digest(authorization or '', 'Bearer '+os.getenv('DPC_TOKEN','taxi-dpc-lab-token')):raise HTTPException(401,'Forbidden')
    with lock:
        out=Path('/data/report-result.json');out.unlink(missing_ok=True)
        cmd=['spark-submit','--master','spark://spark-master:7077','--conf','spark.driver.host=spark-runner','--conf','spark.driver.bindAddress=0.0.0.0','--conf','spark.executor.memory=512m','--conf','spark.executor.cores=1','--conf','spark.cores.max=2','--conf','spark.sql.shuffle.partitions=4','/project/dpc/spark/batch.py']
        try:subprocess.run(cmd,check=True,timeout=540)
        except (subprocess.CalledProcessError,subprocess.TimeoutExpired) as e:raise HTTPException(500,str(e))
        return json.loads(out.read_text(encoding='utf-8'))
