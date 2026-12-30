"""Regenerate the static DPC contract inside the API image."""
import json
from dpc.api import app

def contract():
    data=app.openapi()
    data['servers']=[{'url':'http://localhost:8095'}]
    data['x-course']={'topic':'C14','course':'DPC','routes':{'main':'POST /v1/ride-requests','request_status':'GET /v1/ride-requests/{id}','resource':'GET /v1/district-cars/{id}'}}
    return data
if __name__=='__main__':print(json.dumps(contract(),ensure_ascii=False,indent=2))
