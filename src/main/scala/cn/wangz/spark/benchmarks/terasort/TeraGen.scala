package cn.wangz.spark.benchmarks.terasort

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.US_ASCII
import scala.util.Try

/** Binary GenSort records, split into the key and value columns used by Spark SQL. */
private[terasort] object TeraGen {
  private val RecordsPerGB = 10000000L

  def rowCount(scale: String): Long = {
    if (scale == "tiny") return 100000L
    val gb = Try(scale.toLong).getOrElse(0L)
    require(gb > 0 && gb.toString == scale && gb <= Long.MaxValue / RecordsPerGB,
      s"Invalid TeraSort scale '$scale'. Use tiny or a positive integer in GB.")
    gb * RecordsPerGB
  }

  // GenSort's 128-bit linear congruential sequence, also used by Hadoop TeraGen.
  private val Multiplier = BigInt("2360ed051fc65da44385df649fccf645", 16)
  private val Increment = BigInt("4a696d47726179524950202020202001", 16)
  private val Mask = (BigInt(1) << 128) - 1
  private val Hex = "0123456789ABCDEF".getBytes(US_ASCII)
  private val Padding = "0000000000000000".getBytes(US_ASCII)

  // Compose powers of the transition to start each range at its own record number.
  private def skipAhead(offset: Long): BigInt = {
    var steps = offset
    var state = BigInt(0)
    var a = Multiplier
    var c = Increment
    while (steps > 0) {
      if ((steps & 1) != 0) state = (a * state + c) & Mask
      c = (a * c + c) & Mask
      a = (a * a) & Mask
      steps >>>= 1
    }
    state
  }

  def records(ids: Iterator[Long]): Iterator[(Array[Byte], Array[Byte])] = {
    val range = ids.buffered
    if (!range.hasNext) return Iterator.empty
    var state = skipAhead(range.head)
    range.map { id =>
      state = (Multiplier * state + Increment) & Mask
      val low = state.longValue
      val key = ByteBuffer.allocate(10).putLong((state >> 64).longValue).putShort((low >>> 48).toShort)

      // The value contains a 32-digit record number and 12 hex digits repeated four times.
      val value = ByteBuffer.allocate(90).putShort(0x0011).put(Padding)
      var shift = 60
      while (shift >= 0) {
        value.put(Hex((id >>> shift).toInt & 15))
        shift -= 4
      }
      value.putInt(0x8899AABB)
      shift = 44
      while (shift >= 0) {
        val digit = Hex((low >>> shift).toInt & 15)
        value.put(digit).put(digit).put(digit).put(digit)
        shift -= 4
      }
      value.putInt(0xCCDDEEFF)
      (key.array(), value.array())
    }
  }
}
