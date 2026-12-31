package cn.wangz.spark.benchmarks

import cn.wangz.spark.benchmarks.BenchmarkType.BenchmarkType
import cn.wangz.spark.benchmarks.terasort.TeraSortBenchmarkContext
import cn.wangz.spark.benchmarks.tpcds.TPCDSBenchmarkContext
import cn.wangz.spark.benchmarks.tpch.TPCHBenchmarkContext
import org.apache.spark.sql.SparkSession

trait BenchmarkContext {

  def init(): Unit

  def genDataSQLs: Seq[String]

  def querySQLs: Seq[(String, String)]

  def benchmarkType: BenchmarkType

  def genDataCatalog: String = benchmarkType.toString.toLowerCase

  def genDataNamespace(scale: String): String = {
    val database = scale match {
      case "tiny" => "tiny"
      case s => s"sf$s"
    }
    s"$genDataCatalog.$database"
  }

  def checkFilePath: String = s"check_files_${benchmarkType.toString.toLowerCase}"

  def checksumFileName(name: String): String = s"$name.output.hash"

  def spark: SparkSession
}

abstract class BaseBenchmarkContext(
    sparkSession: SparkSession,
    excludeQueries: Seq[String]) extends BenchmarkContext {

  override def spark: SparkSession = sparkSession

  override def genDataSQLs: Seq[String] = {
    val resName = s"${benchmarkType.toString.toLowerCase}/generate.sql"
    val sqlText = Utils.readResource(resName)
    sqlText.split(";").map(_.trim).filter(_.nonEmpty)
  }

  override def querySQLs: Seq[(String, String)] = {
    allQueries().filterNot(excludeQueries().contains(_)).map(name => {
      val query = Utils.readResource(resourceName(name))
      (name, query)
    })
  }

  def resourceName(name: String): String

  def allQueries(): Seq[String]

  def excludeQueries(): Seq[String] = excludeQueries

}

object BenchmarkContext {
  def apply(
      spark: SparkSession,
      benchmarkType: String,
      scale: String,
      excludeQueries: Seq[String] = Seq.empty): BenchmarkContext = {
    val context = BenchmarkType.withName(benchmarkType.toUpperCase) match {
      case BenchmarkType.TPCDS => new TPCDSBenchmarkContext(spark, excludeQueries)
      case BenchmarkType.TPCH => new TPCHBenchmarkContext(spark, excludeQueries)
      case BenchmarkType.TERASORT => new TeraSortBenchmarkContext(spark, scale, excludeQueries)
    }
    context.init()
    context
  }
}

object BenchmarkType extends Enumeration {
  type BenchmarkType = Value
  val TPCDS, TPCH, TERASORT = Value
}
