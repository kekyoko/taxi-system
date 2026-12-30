"""Real Kafka -> Spark event-time aggregation -> PostgreSQL idempotent sink."""
import os,re
from datetime import timezone
from pyspark.sql import SparkSession,functions as F
from dpc.db import connect,init

init()
RUN=os.getenv('GPS_TOPIC','gps')
if not re.fullmatch(r'gps(?:-[a-z0-9-]{1,80})?',RUN):raise ValueError('Invalid GPS run name')
with connect() as c:c.execute('INSERT INTO dpc_panel_runs(run_id) VALUES (%s) ON CONFLICT(run_id) DO UPDATE SET started_at=now()',(RUN,))
spark=(SparkSession.builder.appName('C14-gps-stream').config('spark.sql.session.timeZone','UTC')
       .config('spark.sql.shuffle.partitions','2').config('spark.sql.streaming.noDataMicroBatches.enabled','true').getOrCreate())
spark.sparkContext.setLogLevel('WARN')
raw=(spark.readStream.format('kafka').option('kafka.bootstrap.servers',os.getenv('KAFKA_BOOTSTRAP','kafka:9092'))
     .option('subscribe',RUN).option('startingOffsets','earliest').option('failOnDataLoss','true').load())
schema='event_id string, car_id string, district string, speed_kmh long, event_time string'
events=raw.select(F.from_json(F.col('value').cast('string'),schema).alias('e')).select('e.*').withColumn('ts',F.to_timestamp('event_time'))
valid=events.filter(F.col('event_id').isNotNull() & F.col('district').isNotNull() & F.col('ts').isNotNull() & F.col('speed_kmh').between(0,300))
# Append output contains finalised windows only. Core dataset is unique; deduplication
# of duplicated source events (O5.1) is not claimed. Replay of a batch is idempotent.
aggregated=(valid.withWatermark('ts',os.getenv('WATERMARK_SECONDS','30')+' seconds')
            .groupBy('district',F.window('ts','1 minute')).agg(F.count('*').alias('samples'),F.sum('speed_kmh').alias('speed_sum')))

def sink(frame,batch_id):
    # Only aggregate output is collected; never add a batch total to existing state.
    rows=frame.collect()
    with connect() as c:
        for r in rows:
            if r.district=='__watermark__':continue
            start=r.window.start.replace(tzinfo=timezone.utc);end=r.window.end.replace(tzinfo=timezone.utc)
            c.execute('''INSERT INTO dpc_panel(run_id,district,window_start,window_end,samples,speed_sum)
                         VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT(run_id,district,window_start) DO UPDATE SET
                         window_end=excluded.window_end,samples=excluded.samples,speed_sum=excluded.speed_sum''',(RUN,r.district,start,end,r.samples,r.speed_sum))
    print('committed aggregate batch',batch_id,'groups',len(rows),flush=True)

query=(aggregated.writeStream.outputMode('append').foreachBatch(sink).option('checkpointLocation','/checkpoint/'+RUN)
       .trigger(processingTime='2 seconds').start())
query.awaitTermination()
