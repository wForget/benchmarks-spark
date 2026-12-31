package cn.wangz.spark.benchmarks.terasort

import cn.wangz.spark.benchmarks.{BaseBenchmarkContext, BenchmarkType}
import org.apache.spark.sql.SparkSession

class TeraSortBenchmarkContext(spark: SparkSession, scale: String, excludeQueries: Seq[String])
    extends BaseBenchmarkContext(spark, excludeQueries) {

  override def init(): Unit = {
    import spark.implicits._
    val rows = TeraGen.rowCount(scale)
    spark.conf.set("TERASORT_TABLE", s"terasort_$scale")
    spark.conf.set("spark.sql.catalog.terasort_sink", classOf[NoopCatalog].getName)

    // The view is lazy. Only generate.sql reads it.
    val partitions = math.max(spark.sparkContext.defaultParallelism, Math.toIntExact(rows / 1000000L))
    spark.range(0, rows, 1, partitions).as[Long]
      .mapPartitions(ids => TeraGen.records(ids))
      .toDF("key", "value")
      .createOrReplaceTempView(genDataNamespace(scale))
  }

  override def benchmarkType: BenchmarkType.Value = BenchmarkType.TERASORT

  override def genDataNamespace(scale: String): String = "teragen"

  override def resourceName(name: String): String = s"terasort/$name.sql"

  override def allQueries(): Seq[String] = Seq("terasort", "repartition", "skewjoin")
}
