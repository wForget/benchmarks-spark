package cn.wangz.spark.benchmarks

import cn.wangz.spark.benchmarks.benchmark.Benchmark
import org.apache.hadoop.fs.Path
import org.apache.spark.benchmark.BenchmarkMetricsListener
import org.apache.spark.internal.Logging
import org.apache.spark.sql.{Row, SparkSession}
import org.rogach.scallop.Subcommand

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters._

class BenchmarkRun(context: BenchmarkContext, conf: BenchmarkConf) extends Logging {

  def run(): Unit = {
    init()

    val benchmarkName = conf.name.getOrElse(s"${context.benchmarkType} ${conf.scale()}")

    val benchmark = new Benchmark(benchmarkName, minNumIters = conf.minNumIters(), warmupTime = 200.millis)
    val sc = spark.sparkContext
    val listener = new BenchmarkMetricsListener

    val queries = context.querySQLs
    require(queries.nonEmpty, "No queries left to run after applying --exclude")

    queries.foreach { case (name, query) =>
      benchmark.addTimerCase(name) { timer =>
        logInfo(s"Running benchmark case: $name")

        val groupId = s"$name-${timer.iteration}"
        if (timer.iteration >= 0) listener.registerIteration(name, groupId)
        sc.setJobGroup(groupId, query)
        timer.startTiming()
        val rows = try {
          spark.sql(query).collect()
        } finally {
          timer.stopTiming()
          sc.clearJobGroup()
        }

        if (conf.checkResult() && context.benchmarkType != BenchmarkType.TERASORT) {
          checkResult(name, rows)
        }
      }
    }

    sc.addSparkListener(listener)
    val resultMap = try {
      val results = benchmark.run()
      val metrics = listener.awaitMetrics(sc)
      results.zip(benchmark.benchmarks).map { case (result, benchmarkCase) =>
        val name = benchmarkCase.name
        name -> result.copy(metrics = metrics(name))
      }.toMap
    } finally {
      sc.removeSparkListener(listener)
    }

    val outputDir = conf.output.getOrElse(".")
    saveResultJsonFile(outputDir, Utils.MAPPER.writeValueAsString(resultMap))
  }

  private def init(): Unit = {
    // use target database
    spark.sql(s"use ${conf.database()}")
  }

  private def checkResult(name: String, rows: Array[Row]): Unit = {
    val checksum = if (rows.nonEmpty) {
      val schema = rows.head.schema
      val tempViewName = s"temp_view_${name.replace('.', '_')}"
      spark.createDataFrame(rows.toList.asJava, schema).createOrReplaceTempView(tempViewName)
      spark.sql(s"select sum(hash(*)) from $tempViewName").collect().head.get(0) + ""
    } else {
      "null"
    }
    val expectedChecksum = readChecksum(name)
    require(checksum == expectedChecksum, s"Checksum mismatch for $name, expected: $expectedChecksum, got: $checksum")
  }

  private def readChecksum(name: String): String = {
    val fileName = context.checksumFileName(name)
    val path = Paths.get(context.checkFilePath, fileName)
    Files.readAllLines(path).asScala.head
  }

  private def saveResultJsonFile(outputDir: String, content: String): Unit = {
    val path = new Path(outputDir, resultFileName)
    val fileSystem = path.getFileSystem(spark.sparkContext.hadoopConfiguration)
    Option(path.getParent).foreach(fileSystem.mkdirs)

    val outputStream = fileSystem.create(path, true)
    try {
      outputStream.write(content.getBytes(StandardCharsets.UTF_8))
    } finally {
      outputStream.close()
    }
  }

  private def resultFileName: String = s"${conf.`type`()}_${conf.scale()}.json"

  private def spark: SparkSession = context.spark
}

class BenchmarkConf extends Subcommand("benchmark") {
  val `type` = opt[String](required = true, descr = "Benchmark type: tpcds, tpch, terasort")
  val scale = opt[String](required = true, descr = "Scale factor: tiny, 1, 10, 100...")
  val name = opt[String](required = false, descr = "The spark benchmark runner name of spark job")
  val output = opt[String](required = false, descr = "The output directory of benchmark result, resolved by Hadoop FileSystem")
  val database = opt[String](required = false, default = Some("default"), descr = "Database name of generated data, default is 'default'")
  val exclude = opt[String](required = false, default = Some(""), descr = "Comma-separated query names to exclude, default is empty")
  val checkResult = opt[Boolean](required = false, default = Some(false), descr = "Check result checksums for TPC-DS and TPC-H only, default is false")
  val minNumIters = opt[Int](required = false, default = Some(3), descr = "Minimum number of iterations to run, default is 3")

  def excludeQueries: Seq[String] = exclude().split(",").iterator.map(_.trim).filter(_.nonEmpty).toSeq
}
