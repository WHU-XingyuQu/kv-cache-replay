#!/usr/bin/env python3
"""Single-host HDFS / Spark sandbox. Service configuration and state are isolated under .runtime."""
import argparse, json, os, signal, subprocess, sys, zipfile
from pathlib import Path
from xml.sax.saxutils import escape

ROOT = Path(__file__).resolve().parent.parent
R = ROOT / ".runtime"
H = Path(os.getenv("HADOOP_HOME", str(R / "hadoop"))).expanduser().resolve()
S = Path(os.getenv("SPARK_HOME", str(R / "spark"))).expanduser().resolve()
JAVA = os.getenv("JAVA_HOME", "/usr/lib/jvm/java-11-openjdk-amd64")
DATASET = ROOT / "dataset-v1"
INPUT = "/kv-cache-replay/input"
RUNS = ROOT / ".runs"
ENV={**os.environ,'JAVA_HOME':JAVA,'HADOOP_HOME':str(H),'HADOOP_CONF_DIR':str(R/'conf/nn'),
     'SPARK_HOME':str(S),'SPARK_LOCAL_IP':'127.0.0.1','PYSPARK_PYTHON':sys.executable,'SPARK_CONF_DIR':str(R/'conf/spark'),
     'OMP_NUM_THREADS':'1','OPENBLAS_NUM_THREADS':'1','MKL_NUM_THREADS':'1'}
COMMON={'fs.defaultFS':'hdfs://127.0.0.1:41900','hadoop.tmp.dir':str(R/'data/tmp')}
HDFS={'dfs.replication':'3','dfs.namenode.rpc-address':'127.0.0.1:41900','dfs.namenode.http-address':'127.0.0.1:41970',
      'dfs.namenode.name.dir':str(R/'data/nn'),'dfs.permissions.enabled':'true',
      'dfs.client.use.datanode.hostname':'true','dfs.datanode.hostname':'127.0.0.1',
      'dfs.namenode.datanode.registration.ip-hostname-check':'false','dfs.namenode.handler.count':'5',
      'dfs.datanode.handler.count':'3','dfs.namenode.safemode.min.datanodes':'3',
      'dfs.blocksize':'1048576','dfs.namenode.fs-limits.min-block-size':'1048576'}

def xml(path,values):
    path.write_text('<?xml version="1.0"?>\n<configuration>\n'+''.join('<property><name>'+escape(k)+'</name><value>'+escape(v)+'</value></property>\n' for k,v in values.items())+'</configuration>\n')

def configure_files():
    for d in ['conf/nn','conf/spark','conf/dn1','conf/dn2','conf/dn3','logs','run','data','events','spark-work1','spark-work2']:(R/d).mkdir(parents=True,exist_ok=True)
    for i,name in enumerate(['nn','dn1','dn2','dn3']):
        conf=R/'conf'/name;xml(conf/'core-site.xml',COMMON)
        values=dict(HDFS)
        if i:
            port=41966+(i-1)*1000
            values.update({'dfs.datanode.data.dir':str(R/f'data/dn{i}'),'dfs.datanode.address':f'127.0.0.1:{port}',
                           'dfs.datanode.http.address':f'127.0.0.1:{port-2}','dfs.datanode.ipc.address':f'127.0.0.1:{port+1}'})
        xml(conf/'hdfs-site.xml',values)
        (R/'run'/name).mkdir(exist_ok=True)
        (conf/'hadoop-env.sh').write_text(f'export JAVA_HOME={JAVA}\nexport HADOOP_PID_DIR={R}/run/{name}\nexport HADOOP_IDENT_STRING=kvtrace-{name}\nexport HADOOP_HEAPSIZE_MAX={512 if i==0 else 256}\nexport HADOOP_OPTS="-XX:ActiveProcessorCount=2"\n')
        (conf/'log4j.properties').write_text('log4j.rootLogger=INFO,console\nlog4j.appender.console=org.apache.log4j.ConsoleAppender\nlog4j.appender.console.layout=org.apache.log4j.PatternLayout\nlog4j.appender.console.layout.ConversionPattern=%d %p %c: %m%n\n')
    (R/'conf/spark/spark-env.sh').write_text(f'export JAVA_HOME={JAVA}\nexport SPARK_LOCAL_IP=127.0.0.1\nexport SPARK_DAEMON_MEMORY=192m\nexport SPARK_DAEMON_JAVA_OPTS="-XX:ActiveProcessorCount=2"\n')
    (R/'conf/spark/spark-defaults.conf').write_text(f'''spark.master spark://127.0.0.1:41707
spark.driver.host 127.0.0.1
spark.driver.bindAddress 127.0.0.1
spark.driver.port 41720
spark.blockManager.port 41721
spark.ui.port 41840
spark.driver.memory 640m
spark.executor.memory 512m
spark.executor.cores 1
spark.cores.max 2
spark.default.parallelism 4
spark.sql.shuffle.partitions 4
spark.sql.adaptive.enabled false
spark.eventLog.enabled true
spark.eventLog.dir {(R/'events').as_uri()}
spark.history.fs.logDirectory {(R/'events').as_uri()}
spark.history.ui.port 41809
spark.driver.extraJavaOptions -XX:ActiveProcessorCount=2
spark.executor.extraJavaOptions -XX:ActiveProcessorCount=1
''')
    with zipfile.ZipFile(R/'kvtrace.zip','w',zipfile.ZIP_DEFLATED) as out:
        for p in (ROOT/'project/kvtrace').glob('*.py'):out.write(p,'kvtrace/'+p.name)

def configure():
    configure_files()
    if not (H/'bin/hdfs').is_file() or not (S/'bin/spark-submit').is_file():
        raise RuntimeError('Set HADOOP_HOME and SPARK_HOME before configuring the cluster.')
    if not (R/'data/nn/current/VERSION').exists():
        subprocess.run([str(H/'bin/hdfs'),'--config',str(R/'conf/nn'),'namenode','-format','-nonInteractive','-clusterId','CID-kv-cache-replay'],env=ENV,check=True,stdout=(R/'logs/format.log').open('w'),stderr=subprocess.STDOUT)

def alive(pid):
    if not isinstance(pid,int) or pid <= 1:raise ValueError('Invalid process ID')
    try:os.kill(pid,0);return Path(f'/proc/{pid}/stat').read_text().split(')')[1].split()[0]!='Z'
    except ProcessLookupError:return False

def start(name,command,extra=None):
    pidfile=R/'run'/f'{name}.json'
    if pidfile.exists():
        old=json.loads(pidfile.read_text())['pid']
        if alive(old):
            if Path(f'/proc/{old}/cwd').resolve() != R.resolve() or os.getpgid(old) != old:
                raise RuntimeError('PID belongs to another process')
            return
    with (R/'logs'/f'{name}.log').open('a') as log:
        p=subprocess.Popen(command,env={**ENV,**(extra or {})},cwd=R,stdout=log,stderr=subprocess.STDOUT,start_new_session=True)
    pidfile.write_text(json.dumps({'pid':p.pid,'command':command,'root':str(R)}))

def start_storage():
    start('namenode',[str(H/'bin/hdfs'),'--config',str(R/'conf/nn'),'namenode'])
    for i in range(1,4):start('datanode'+str(i),[str(H/'bin/hdfs'),'--config',str(R/f'conf/dn{i}'),'datanode'])

def start_compute():
    start('spark-master',[str(S/'bin/spark-class'),'org.apache.spark.deploy.master.Master','--host','127.0.0.1','--port','41707','--webui-port','41808'])
    for i in [1,2]:start(f'spark-worker{i}',[str(S/'bin/spark-class'),'org.apache.spark.deploy.worker.Worker','--host','127.0.0.1','--port',str(41710+i),'--webui-port',str(41810+i),'--cores','1','--memory','768m','--work-dir',str(R/f'spark-work{i}'),'spark://127.0.0.1:41707'])
    start('spark-history',[str(S/'bin/spark-class'),'org.apache.spark.deploy.history.HistoryServer'])

def stop(names):
    for name in names:
        path=R/'run'/f'{name}.json'
        if not path.exists():continue
        rec=json.loads(path.read_text());pid=rec['pid']
        if alive(pid):
            if (pid <= 1 or rec.get('root') != str(R) or os.getpgid(pid) != pid
                    or Path(f'/proc/{pid}/cwd').resolve() != R.resolve()):
                raise RuntimeError('Refusing to stop an unrelated process')
            os.killpg(pid,signal.SIGTERM)
        path.unlink()

def hdfs(*args,**kw):return subprocess.run([str(H/'bin/hdfs'),'--config',str(R/'conf/nn'),'dfs',*args],env=ENV,check=True,**kw)

def load():
    files = [DATASET / "manifest.json", *sorted(DATASET.glob("*.jsonl"))]
    if len(files) < 2 or not files[0].is_file():
        raise RuntimeError("Generate the synthetic dataset before loading HDFS.")
    hdfs("-mkdir", "-p", INPUT)
    hdfs("-put", "-f", *map(str,files), INPUT)


def run(label, haserve_horizon=0):
    if not label or not label.replace("-", "").isalnum() or label == "local":
        raise ValueError("Choose a new alphanumeric run label, with optional hyphens.")
    dest = RUNS / label
    count = json.loads((DATASET / "manifest.json").read_text(encoding="utf8"))["total_events"]
    uri = COMMON["fs.defaultFS"] + "/kv-cache-replay/results/" + label
    cmd = [str(S / "bin/spark-submit"), "--py-files", str(R / "kvtrace.zip"),
           str(ROOT / "project/analyze_spark.py"),
           "--input", COMMON["fs.defaultFS"] + INPUT + "/*.jsonl",
           "--hdfs-output", uri, "--local-output", str(dest), "--expected-events", str(count)]
    if haserve_horizon:
        cmd += ["--haserve-horizon", str(haserve_horizon)]
    with (R / "logs" / (label + ".log")).open("w") as log:
        subprocess.run(cmd, env=ENV, cwd=ROOT/"project", stdout=log, stderr=subprocess.STDOUT, check=True)
    remote = hdfs("-cat", uri + "/results.json", capture_output=True, timeout=30)
    if remote.stdout != (dest/"results.json").read_bytes():
        raise RuntimeError("HDFS and local results differ")
    return dest


if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('action',choices=['prepare','configure','start','compute-start','compute-stop','stop','load','run']);p.add_argument('--label',default='baseline');p.add_argument('--haserve-horizon',type=int,default=0);a=p.parse_args()
    if a.action=='prepare':configure_files()
    elif a.action=='configure':configure()
    elif a.action=='start':start_storage();start_compute()
    elif a.action=='compute-start':start_compute()
    elif a.action=='compute-stop':stop(['spark-worker1','spark-worker2','spark-master','spark-history'])
    elif a.action=='stop':stop(['spark-worker1','spark-worker2','spark-master','spark-history','datanode1','datanode2','datanode3','namenode'])
    elif a.action=='load':load()
    elif a.action=='run':
        result=run(a.label,a.haserve_horizon)
        print('HDFS and local results match:',a.label)
