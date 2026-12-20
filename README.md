# KV Cache Replay

从合成的 KV 块访问轨迹出发，比较 FIFO、LRU、LFU 和 HAServe-DART 在不同缓存容量下的行为。回放器按租户隔离缓存，记录请求命中率、字节命中率、回源字节数、淘汰次数与峰值占用。

## 快速开始

在仓库根目录运行。本地模式使用 Python 3.10 及以上版本，仅依赖标准库。

```bash
python -X utf8 project/run_demo.py
python -X utf8 project/phase_shift_counts.py
python -X utf8 -m unittest discover -s tests -v
```

首次运行会在 `dataset-v1/` 生成 12 个合成轨迹分片和一份清单，输出保存在 `.runs/local/`。用 `python project/run_demo.py --last` 读取上次的结果。热点切换分段统计写在 `.runs/phase-shift-counts.csv`。

### 网页查看

```bash
python project/dashboard.py
```

访问 [本地页面](http://127.0.0.1:41880/)，选择负载和统计口径。点击“运行回放”可重新计算，按 Ctrl+C 结束网页服务。

## 实验设置

默认随机种子为 `42`。每类负载包含 4 个租户，每个租户有 2,000 次访问。每次访问一个 128、256 或 384 KiB 的块。每种策略分别在 1、2、4 MiB 配额下回放。

| 负载 | 生成方式 |
| --- | --- |
| 对话重用 | 以 82% 的概率访问前 8 个常用块，其余从另外 120 个块中抽取。 |
| 上下文扫描 | 依次访问 64 个块，再在前 6 个块中重复访问 128 次。 |
| 热点切换 | 每 500 次切换一组 8 个热块。以 88% 的概率从当期热块抽取，其余从全部 128 个块中抽取。 |

DART 取自 HAServe 的需求感知保留规则。这里把一个块看作独立前缀，每批 32 条请求同时到达，按原顺序服务。需要腾出空间时，先淘汰当前批次中等待需求最少的驻留块，同需求按 LRU 决定。处理完本批后才释放下一批。批次大小取 1 时，DART 的淘汰结果与 LRU 一致。

请求命中率以访问次数为分母，字节命中率以请求字节总量为分母。热点切换统计分别计算整个轨迹、每次切换后 32 次访问及其余访问中的命中差异，窗口边界不改变原有分批。

### 自定义数据与对照组

选择空目录生成另一份输入。下面的命令会分别运行三策略和四策略回放。

```bash
python project/generate_trace.py --seed 7 --output .runs/sample
python project/reference_analysis.py --dataset .runs/sample --output .runs/baseline.json
python project/reference_haserve.py --dataset .runs/sample --horizon 32 --output .runs/dart.json
python -X utf8 project/phase_shift_counts.py --dataset .runs/sample --reference .runs/dart.json --output .runs/sample-counts.csv
```

## 可选的 HDFS 与 Spark 回放

`project/cluster.py` 提供单台 Linux 主机的实验配置，使用 1 个 NameNode、3 个 DataNode、1 个 Spark Master 和 2 个 Worker。准备 JDK 11、Hadoop 3.3.6、Spark 3.5.7 及兼容的 Python 3.10 或 3.11，设置本机的 `JAVA_HOME`、`HADOOP_HOME` 和 `SPARK_HOME`。服务使用单独的 `.runtime/` 目录。只生成配置和分发包时，执行 `python3 project/cluster.py prepare`。

在独立的实验环境中先执行本地回放，随后初始化并启动集群。首次配置会在 `.runtime/data/nn/` 初始化 NameNode。

```bash
python3 project/run_demo.py
python3 project/cluster.py configure
python3 project/cluster.py start
"$HADOOP_HOME/bin/hdfs" --config "$PWD/.runtime/conf/nn" dfsadmin -report
```

确认三个 DataNode 上线、HDFS 退出安全模式、两个 Worker 注册完成后执行以下命令。

```bash
python3 project/cluster.py load
python3 project/run_demo.py --spark
python3 project/dashboard.py --spark
```

Spark 按 `workload` 和 `tenant_id` 重分区，分区内按组键和 `event_index` 排序，再用 `mapPartitions` 回放。结果写入 HDFS 的 `/kv-cache-replay/results/spark/` 和本地 `.runs/spark/`。程序回读 HDFS 中的 JSON 并与本地副本比较。若已生成本地回放结果，还会检查两种执行方式能否得到相同的计数。重复运行会更新同名结果。

结束网页服务后执行 `python3 project/cluster.py stop` 关闭实验集群。

## 代码入口

| 文件 | 作用 |
| --- | --- |
| `project/generate_trace.py` | 按固定种子生成轨迹和文件摘要 |
| `project/kvtrace/cache.py` | FIFO、LRU、LFU 的按字节淘汰与计数 |
| `project/kvtrace/haserve_dart.py` | 请求分批和 DART 保留规则 |
| `project/analyze_spark.py` | 分布式回放及 Parquet、JSON 输出 |
| `project/reference_analysis.py`、`project/reference_haserve.py` | 在本地逐文件计算和汇总 |
| `project/phase_shift_counts.py` | 按窗口交叉统计 LRU 与 DART 的命中情况 |
| `project/run_demo.py`、`project/dashboard.py`、`project/dashboard.html` | 命令行和本地网页 |
| `tests/` | 淘汰顺序、容量边界、请求可见性和等价性测试 |
