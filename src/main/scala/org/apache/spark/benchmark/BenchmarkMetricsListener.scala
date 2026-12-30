package org.apache.spark.benchmark

import org.apache.spark.{SparkContext, Success}
import org.apache.spark.executor.TaskMetrics
import org.apache.spark.scheduler.{SparkListener, SparkListenerStageCompleted, SparkListenerStageSubmitted, SparkListenerTaskEnd}

import scala.collection.mutable
import scala.concurrent.duration.DurationInt

/** Collects task totals for the job groups of measured benchmark iterations. */
final class BenchmarkMetricsListener extends SparkListener {
  private val queries = mutable.Map.empty[String, Totals]
  // Only the group lookup is shared by the benchmark thread and Spark's listener thread.
  private val groups = mutable.Map.empty[String, Totals]
  private val stages = mutable.Map.empty[(Int, Int), Totals]

  def registerIteration(query: String, groupId: String): Unit = synchronized {
    val totals = queries.getOrElseUpdate(query, new Totals)
    totals.iterations += 1
    groups(groupId) = totals
  }

  override def onStageSubmitted(event: SparkListenerStageSubmitted): Unit = synchronized {
    val stage = event.stageInfo
    Option(event.properties).flatMap(p => groups.get(p.getProperty(SparkContext.SPARK_JOB_GROUP_ID)))
      .foreach(totals => stages((stage.stageId, stage.attemptNumber())) = totals)
  }

  override def onTaskEnd(event: SparkListenerTaskEnd): Unit = {
    if (event.reason == Success && event.taskMetrics != null) {
      stages.get((event.stageId, event.stageAttemptId)).foreach(_.add(event.taskMetrics))
    }
  }

  override def onStageCompleted(event: SparkListenerStageCompleted): Unit = {
    val stage = event.stageInfo
    stages.remove((stage.stageId, stage.attemptNumber()))
  }

  def awaitMetrics(sc: SparkContext): Map[String, Map[String, Double]] = {
    // Spark dispatches listener events asynchronously. Drain once, outside all timed sections.
    sc.listenerBus.waitUntilEmpty(30.seconds.toMillis)
    queries.iterator.map { case (name, totals) => name -> totals.averages }.toMap
  }

  private class Totals {
    var iterations = 0
    private var shuffleReadBytes = 0L
    private var shuffleReadRecords = 0L
    private var shuffleFetchWaitTimeMs = 0L
    private var shuffleWriteBytes = 0L
    private var shuffleWriteRecords = 0L
    private var shuffleWriteTimeNs = 0L
    private var memoryBytesSpilled = 0L
    private var diskBytesSpilled = 0L

    def add(metrics: TaskMetrics): Unit = {
      val read = metrics.shuffleReadMetrics
      val write = metrics.shuffleWriteMetrics
      shuffleReadBytes += read.totalBytesRead
      shuffleReadRecords += read.recordsRead
      shuffleFetchWaitTimeMs += read.fetchWaitTime
      shuffleWriteBytes += write.bytesWritten
      shuffleWriteRecords += write.recordsWritten
      shuffleWriteTimeNs += write.writeTime
      memoryBytesSpilled += metrics.memoryBytesSpilled
      diskBytesSpilled += metrics.diskBytesSpilled
    }

    def averages: Map[String, Double] = Map(
      "shuffleReadBytes" -> shuffleReadBytes.toDouble / iterations,
      "shuffleReadRecords" -> shuffleReadRecords.toDouble / iterations,
      "shuffleFetchWaitTimeMs" -> shuffleFetchWaitTimeMs.toDouble / iterations,
      "shuffleWriteBytes" -> shuffleWriteBytes.toDouble / iterations,
      "shuffleWriteRecords" -> shuffleWriteRecords.toDouble / iterations,
      "shuffleWriteTimeMs" -> shuffleWriteTimeNs / 1000000.0 / iterations,
      "memoryBytesSpilled" -> memoryBytesSpilled.toDouble / iterations,
      "diskBytesSpilled" -> diskBytesSpilled.toDouble / iterations)
  }
}
