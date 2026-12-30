"""Spark DataFrame report: district dimension join + hourly grouped sums."""
import json, os
from pathlib import Path
from pyspark.sql import SparkSession, functions as F, types as T

DATA=Path(os.getenv('DATA_DIR','/data'))
OUT=Path(os.getenv('REPORT_OUTPUT','/data/report-result.json'))
spark=SparkSession.builder.appName('C14-batch').config('spark.sql.session.timeZone','UTC').getOrCreate()
spark.sparkContext.setLogLevel('WARN')
try:
    schema='ride_id string, district string, start string, km long, amount_minor long'
    hist=spark.read.schema(schema).json(str(DATA/'history.jsonl'))
    dimension=spark.read.schema('district string, name string').json(str(DATA/'districts.jsonl'))
    # Optional parquet exercise. Real report still uses identical logical rows.
    if os.getenv('DPC_PARQUET','0')=='1':
        hist.write.mode('overwrite').parquet(str(DATA/'history.parquet'))
        dimension.write.mode('overwrite').parquet(str(DATA/'districts.parquet'))
        hist=spark.read.parquet(str(DATA/'history.parquet'));dimension=spark.read.parquet(str(DATA/'districts.parquet'))
    report=(hist.join(dimension,'district').withColumn('hour',F.date_format(F.date_trunc('hour',F.to_timestamp('start')),"yyyy-MM-dd'T'HH:mm:ss'Z'"))
            .groupBy('district','name','hour').agg(F.count('*').alias('rides'),F.sum('amount_minor').alias('amount_minor'),F.sum('km').alias('km'))
            .withColumnRenamed('name','district_name').orderBy('district','hour'))
    report.explain(mode='formatted')
    # Only compact aggregate groups are returned to driver; raw rides stay distributed.
    result=[r.asDict() for r in report.collect()]
    tmp=OUT.with_suffix('.tmp');tmp.write_text(json.dumps(result,ensure_ascii=False,indent=2),encoding='utf-8');tmp.replace(OUT)
    print('Spark report groups:',len(result),flush=True)
finally:spark.stop()
