#!/usr/bin/env python3
"""Read access traces through HDFS and distribute bounded cache replay to Spark workers."""
import argparse, datetime, hashlib, json, time
from pathlib import Path
from pyspark.sql import SparkSession, functions as S, types as T
from kvtrace.cache import evaluate_sorted_partition, add_rates, COUNTERS

def main():
    p=argparse.ArgumentParser();p.add_argument('--input',required=True);p.add_argument('--hdfs-output',required=True)
    p.add_argument('--local-output',type=Path,required=True);p.add_argument('--budgets',default='1048576,2097152,4194304')
    p.add_argument('--partitions',type=int,default=4);p.add_argument('--expected-events',type=int,required=True)
    p.add_argument('--haserve-horizon',type=int,default=0)
    a=p.parse_args();budgets=tuple(int(x) for x in a.budgets.split(','));start=time.monotonic()
    spark=SparkSession.builder.appName('kv-cache-replay'+('-HAServe-DART' if a.haserve_horizon else '')).getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    schema=T.StructType([T.StructField('workload',T.StringType(),False),T.StructField('tenant_id',T.StringType(),False),T.StructField('event_index',T.LongType(),False),T.StructField('timestamp_ms',T.LongType(),False),T.StructField('block_id',T.StringType(),False),T.StructField('kv_bytes',T.LongType(),False)])
    df=spark.read.schema(schema).option('mode','FAILFAST').json(a.input)
    count=df.count();assert count==a.expected_events,(count,a.expected_events)
    fields=['workload','tenant_id','policy','budget_bytes',*COUNTERS]
    output_schema=T.StructType([T.StructField(k,T.StringType() if k in ('workload','tenant_id','policy') else T.LongType(),False) for k in fields])
    sorted_rows=df.repartition(a.partitions,'workload','tenant_id').sortWithinPartitions('workload','tenant_id','event_index')
    def replay(rows):
        if a.haserve_horizon:
            from kvtrace.haserve_dart import evaluate_sorted_partition as dart_replay
            replayed=dart_replay(rows,budgets,a.haserve_horizon)
        else:replayed=evaluate_sorted_partition(rows,budgets)
        for r in replayed:
            yield tuple(r[k] for k in fields)
    results=spark.createDataFrame(sorted_rows.rdd.mapPartitions(replay),output_schema)
    # Only the small result table is collected; raw traces stay distributed.
    collected=results.collect()
    result_df=spark.createDataFrame(collected,output_schema)
    result_df.coalesce(2).write.mode('overwrite').parquet(a.hdfs_output.rstrip('/')+'/per_tenant')
    summary=result_df.groupBy('workload','policy','budget_bytes').agg(*[(S.max(k) if k=='peak_resident_bytes' else S.sum(k)).alias(k) for k in COUNTERS]).orderBy('workload','policy','budget_bytes')
    data={'summary':[add_rates(r.asDict()) for r in summary.collect()],
          'per_tenant':[add_rates(r.asDict()) for r in sorted(collected,key=lambda r:(r['workload'],r['tenant_id'],r['policy'],r['budget_bytes']))]}
    blob=(json.dumps(data,ensure_ascii=False,sort_keys=True,separators=(',',':'))+'\n').encode('utf8')
    a.local_output.mkdir(parents=True,exist_ok=True);(a.local_output/'results.json').write_bytes(blob)
    uri=a.hdfs_output.rstrip('/')+'/results.json'
    jpath=spark._jvm.org.apache.hadoop.fs.Path(uri);fs=jpath.getFileSystem(spark._jsc.hadoopConfiguration())
    stream=fs.create(jpath,True)
    try:stream.write(bytearray(blob))
    finally:stream.close()
    record={'at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),'application_id':spark.sparkContext.applicationId,'spark_version':spark.version,'events':count,'partitions':a.partitions,'budgets':budgets,'policies':['FIFO','LRU','LFU'],'summary_sha256':hashlib.sha256(blob).hexdigest(),'summary_rows':len(data['summary']),'per_tenant_rows':len(data['per_tenant']),'elapsed_seconds':round(time.monotonic()-start,3)}
    if a.haserve_horizon:
        record.update(policies=['FIFO','LRU','LFU','HASERVE_DART'],haserve_horizon=a.haserve_horizon,
            arrival_protocol='Simultaneous release of consecutive H requests; FIFO within each cohort; next cohort invisible until current one drains',
            mechanism='HAServe v2 Eq.(5), section4.4 and appendixA.2: demand-aware soft-anchor leaf retention; depth-one prefix adaptation; LRU ties')
    (a.local_output/'spark-run.json').write_text(json.dumps(record,ensure_ascii=False,indent=2),encoding='utf8')
    print('KVTRACE_RESULT '+json.dumps({k:record[k] for k in ('events','summary_rows','per_tenant_rows','summary_sha256','elapsed_seconds')}),flush=True)
    spark.stop()
if __name__=='__main__':main()
