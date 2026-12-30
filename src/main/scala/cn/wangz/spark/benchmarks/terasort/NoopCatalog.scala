package cn.wangz.spark.benchmarks.terasort

import org.apache.spark.sql.catalyst.analysis.NoSuchTableException
import org.apache.spark.sql.connector.catalog.{Identifier, Table, TableCatalog, TableChange}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.execution.datasources.noop.NoopDataSource
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

import java.util

/**
 * Spark 3.5's Hive session catalog tries to read a CTAS target as a V1 relation.
 * Expose Spark's write-only V2 noop sink directly, retaining no table between iterations.
 */
class NoopCatalog extends TableCatalog {
  override def initialize(name: String, options: CaseInsensitiveStringMap): Unit = ()
  override def name(): String = "terasort_sink"

  override def createTable(
      ident: Identifier,
      schema: StructType,
      partitions: Array[Transform],
      properties: util.Map[String, String]): Table = {
    require(ident.name() == "noop_table" && properties.get(TableCatalog.PROP_PROVIDER) == "noop",
      "The TeraSort catalog only accepts noop_table USING noop")
    new NoopDataSource().getTable(CaseInsensitiveStringMap.empty())
  }

  override def listTables(namespace: Array[String]): Array[Identifier] = Array.empty
  override def tableExists(ident: Identifier): Boolean = false
  override def loadTable(ident: Identifier): Table = throw new NoSuchTableException(ident)
  override def dropTable(ident: Identifier): Boolean = false
  override def alterTable(ident: Identifier, changes: TableChange*): Table =
    throw new UnsupportedOperationException(s"Cannot alter $ident with ${changes.mkString(", ")}")
  override def renameTable(from: Identifier, to: Identifier): Unit = throw new NoSuchTableException(from)
}
