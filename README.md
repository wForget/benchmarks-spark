# benchmarks-spark

## Overview

This framework runs TPC-DS, TPC-H, and TeraSort benchmarks on Apache Spark.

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
  benchmarks-spark-1.0-SNAPSHOT.jar \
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
  -e, --exclude  <arg>         Comma-separated query names to exclude, default is empty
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
  benchmarks-spark-1.0-SNAPSHOT.jar \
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
  benchmarks-spark-1.0-SNAPSHOT.jar \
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

## Compare results

The comparison script is used to compare multiple benchmark result files. It is mostly copied from [datafusion-benchmarks](https://github.com/apache/datafusion-benchmarks/blob/main/scripts/generate-comparison.py).

Example of comparing two benchmark result files:

```
python scripts/generate-comparison.py \
  benchmark-results/vanilla/tpcds_1.json benchmark-results/comet/tpcds_1.json \
  --labels "Spark" "Comet" --benchmark "tpcds" --title "tpcds-1"
```

## License

This project is licensed under the [Apache License, Version 2.0](LICENSE).
