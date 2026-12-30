"""Send the unique fixed GPS fixture in phases; call each phase only once per clean run."""
import argparse,json,time,os
from pathlib import Path
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient,NewTopic
from kafka.errors import TopicAlreadyExistsError
from dpc.reference import rows

def main():
    p=argparse.ArgumentParser();p.add_argument('phase',choices=['first','second','all','create']);p.add_argument('--topic',default='gps');a=p.parse_args()
    broker=os.getenv('KAFKA_BOOTSTRAP','kafka:9092')
    admin=KafkaAdminClient(bootstrap_servers=broker,request_timeout_ms=15000)
    try:admin.create_topics([NewTopic(a.topic,num_partitions=1,replication_factor=1)])
    except TopicAlreadyExistsError:pass
    finally:admin.close()
    if a.phase=='create':print('topic ready',a.topic);return
    ev=list(rows(Path(os.getenv('DATA_DIR','/data'))/'gps.jsonl'))
    ev=ev[:6] if a.phase=='first' else ev[6:] if a.phase=='second' else ev
    producer=KafkaProducer(bootstrap_servers=broker,acks='all',value_serializer=lambda x:json.dumps(x).encode())
    for e in ev:
        producer.send(a.topic,partition=0,value=e).get(timeout=15)
        if e['district']=='__watermark__':time.sleep(5)
    producer.flush();producer.close();print('sent',len(ev),'events, phase',a.phase)
if __name__=='__main__':main()
