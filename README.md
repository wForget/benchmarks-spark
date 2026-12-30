# Benchmarks of spark native engine

## Overview

This is a benchmark framework for Apache Spark, I use it to benchmark spark native engines.

## Generate data

The framework generates datasets in the Spark warehouse using the
[Apache Kyuubi connector](https://kyuubi.readthedocs.io/en/master/connector/spark/tpcds.html)
for TPC-DS and TPC-H and a built-in generator for TeraSort.

Usage:

```
Main class: cn.wangz.spark.benchmarks.Main

Subcommand: data
  -c, --check-file-gen    Generate checksum files for TPC-DS and TPC-H only
  -d, --database  <arg>   Database name of generated data
  -f, --format  <arg>     Data format of generated data: parquet, orc, csv...
  -s, --scale  <arg>      Scale factor: tiny, 1, 10, 100...
  -t, --type  <arg>       Benchmark type: tpcds, tpch, terasort
  -h, --help              Show help message
```

An example of generating a local dataset:

```
WAREHOUSE_PATH=/path/to/data/warehouse
METASTORE_PATH=/path/to/data/metastore
$SPARK_HOME/bin/spark-submit \
  --master local[*] \
  --conf spark.sql.warehouse.dir=$WAREHOUSE_PATH \
  --conf spark.sql.catalogImplementation=hive \
  --conf spark.hadoop.javax.jdo.option.ConnectionURL=jdbc:derby:\;databaseName=$METASTORE_PATH\;create=true \
  --class cn.wangz.spark.benchmarks.Main \
  benchmarks-spark-native-1.0-SNAPSHOT.jar \
  data --type=tpcds --scale=1
```

## Run queries

Run benchmark queries on spark.

Usage:

```
Main class: cn.wangz.spark.benchmarks.Main

Subcommand: benchmark
  -c, --check-result           Check result checksums for TPC-DS and TPC-H only, default is false
  -d, --database  <arg>        Database name of generated data, default is 'default'
  -m, --min-num-iters  <arg>   Minimum number of iterations to run, default is 3
  -o, --output  <arg>          The output directory of benchmark result, resolved by Hadoop FileSystem
  -s, --scale  <arg>           Scale factor: tiny, 1, 10, 100...
  -t, --type  <arg>            Benchmark type: tpcds, tpch, terasort
  -h, --help                   Show help message
```

Example of running spark vanilla and comet benchmark:

```
# Run vanilla spark benchmark
WAREHOUSE_PATH=/path/to/data/warehouse
METASTORE_PATH=/path/to/data/metastore
$SPARK_HOME/bin/spark-submit \
  --master local[4] \
  --conf spark.sql.warehouse.dir=$WAREHOUSE_PATH \
  --conf spark.hadoop.javax.jdo.option.ConnectionURL=jdbc:derby:\;databaseName=$METASTORE_PATH\;create=true \
  --conf spark.driver.memory=4g \
  --class cn.wangz.spark.benchmarks.Main \
  benchmarks-spark-native-1.0-SNAPSHOT.jar \
  benchmark --type=tpcds --scale=1 --output=benchmark-results/vanilla

# Run spark benchmark with comet
cp comet-spark-spark${{ spark-binary-version }}_${{ scala-binary-version }}-*.jar $SPARK_HOME/jars
WAREHOUSE_PATH=/path/to/data/warehouse
METASTORE_PATH=/path/to/data/metastore
$SPARK_HOME/bin/spark-submit \
  --master local[4] \
  --conf spark.sql.warehouse.dir=$WAREHOUSE_PATH \
  --conf spark.hadoop.javax.jdo.option.ConnectionURL=jdbc:derby:\;databaseName=$METASTORE_PATH\;create=true \
  --conf spark.driver.memory=4g \
  --conf spark.plugins=org.apache.spark.CometPlugin \
  --conf spark.comet.enabled=true \
  --conf spark.shuffle.manager=org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager \
  --conf spark.memory.offHeap.enabled=true \
  --conf spark.memory.offHeap.size=8g \
  --conf spark.comet.columnar.shuffle.unifiedMemoryAllocatorTest=true \
  --class cn.wangz.spark.benchmarks.Main \
  benchmarks-spark-native-1.0-SNAPSHOT.jar \
  benchmark --type=tpcds --scale=1 --output=benchmark-results/comet
```

The `--output` path is resolved by Hadoop FileSystem and is treated as a directory. The result file name is generated automatically as `<benchmark>_<scale>.json`.

For example, to write benchmark results to a local directory:

```
benchmark --type=tpcds --scale=1 --output=file:///tmp/benchmark-results/vanilla
```

This command writes `tpcds_1.json` into that directory.

To write benchmark results to HDFS directly:

```
benchmark --type=tpcds --scale=1 --output=hdfs://namenode:8020/benchmarks/vanilla
```

### Result format

Each query now maps to an object with its mean, best and sample standard
deviation in milliseconds and a `metrics` map. For example, one query in
`terasort_tiny.json` might look like this.

```json
{
  "terasort": {
    "avgMs": 220.0,
    "bestMs": 200.0,
    "stdevMs": 20.0,
    "metrics": {
      "shuffleReadBytes": 5746500.0,
      "shuffleReadRecords": 100000.0,
      "shuffleFetchWaitTimeMs": 0.0,
      "shuffleWriteBytes": 5746500.0,
      "shuffleWriteRecords": 100000.0,
      "shuffleWriteTimeMs": 28.75,
      "memoryBytesSpilled": 0.0,
      "diskBytesSpilled": 0.0
    }
  }
}
```

The listener sums Spark task metrics across all successful tasks in each
measured iteration, then averages those totals across iterations. Warm-up
and checksum jobs are excluded. Shuffle reads include local and remote data.
Fetch wait and write times sum task time, so they can exceed wall-clock time.
The comparison script accepts both this format and older files that store
only the mean time per query.

## Compare Spark shuffle managers in GitHub Actions

Open **Actions → Spark Shuffle Benchmark (Celeborn and Uniffle) → Run workflow**.
Select `tpch` (default), `tpcds` or `terasort` and a scale factor of `tiny`, `1` (default), or `10`.
Use `tpch` with `tiny` for a quick integration check.

Each [workflow run](.github/workflows/benchmark-shuffle.yml) builds the services
and Spark 3.5.4 clients from [Celeborn `main`](https://github.com/apache/celeborn/tree/main)
and [Uniffle `master`](https://github.com/apache/uniffle/tree/master) in parallel.
The build summaries link to the exact commits used.

The workflow reuses the benchmark build and dataset cache. It runs Spark's
default shuffle, Celeborn and Uniffle sequentially on one runner with
Spark 3.5.4, Java 17, `local[4]`, an 8 GiB driver and Kryo.
Each service runs one worker or shuffle server alongside Spark, with 1 GiB of
heap and 1 GiB of direct memory. Celeborn stores shuffle files on local disk
(`HDD`) and limits read buffers to 10% of direct memory. Uniffle uses a
512 MiB memory buffer and spills to local disk (`MEMORY_LOCALFILE`).
Timings include CPU and disk contention on the runner and do not measure
cross-host networking.

The job summary shows the sum of mean query times in milliseconds. Download
`shuffle_<benchmark>-<scale>` for the three JSON files, total and per-query
charts, and speedups relative to Spark. On failure, the workflow also uploads
available service logs in `shuffle_logs_<benchmark>-<scale>`.

Download `shuffle_event_logs_<benchmark>-<scale>` for Zstandard-compressed
Spark event logs, including available logs from failed runs. Point the Spark
History Server's `spark.history.fs.logDirectory` at the extracted `vanilla/`,
`celeborn/` or `uniffle/` directory. Job group IDs such as `q88-0` identify the
query and iteration. Iteration `-1` is a warm-up.

The `profile-cpu` input is enabled by default. It uses
[async-profiler 4.6](https://github.com/async-profiler/async-profiler/releases/tag/v4.6)
to sample CPU and wall time together for each Spark driver and shuffle service JVM.
The workflow converts each JVM's JFR recording into two flame graphs.

| Profile | Sampling interval | Artifact |
| --- | --- | --- |
| CPU | 10 ms | `shuffle_cpu_<benchmark>-<scale>` |
| Wall clock | 50 ms, including sleeping and blocked threads | `shuffle_wall_<benchmark>-<scale>` |

Open the same HTML file (for example, `celeborn-driver.html`) in both artifacts
to compare CPU work and waiting. Disable `profile-cpu` to skip both sampling
modes. Spark event logging stays enabled.

If a Spark driver or shuffle service JVM runs out of heap, download the
`.hprof` files from `shuffle_heap_dumps_<benchmark>-<scale>` within 3 days.
Each filename identifies the engine and process, for example
`celeborn-driver.hprof` or `celeborn-worker.hprof`. Heap dumps can contain
sensitive runtime data.

## Compare results

The comparison script is used to compare multiple benchmark result files. It is mostly copied from [datafusion-benchmarks](https://github.com/apache/datafusion-benchmarks/blob/main/scripts/generate-comparison.py).

Example of comparing two benchmark result files:

```
python scripts/generate-comparison.py \
  benchmark-results/vanilla/tpcds_1.json benchmark-results/comet/tpcds_1.json \
  --labels "Spark" "Comet" --benchmark "tpcds" --title "tpcds-1"
```
