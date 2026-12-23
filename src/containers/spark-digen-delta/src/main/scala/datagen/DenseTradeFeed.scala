package datagen

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StructType
import org.apache.spark.storage.StorageLevel

/** Adds independent cash purchases immediately after observed completed market buys.
  * Each new trade opens its own holding lot and produces one cash debit. The
  * account, security, and event time come from the observed trade, so the
  * existing customer, account, and market feeds need no synthetic records.
  */
private[datagen] class DenseTradeFeed(
    spark: SparkSession, pool: DataFrame, initialTrades: DataFrame,
    tradeSchema: StructType, nativeRows: Long, targetRows: Long,
) {
  import spark.implicits._

  private val bundleSize = 3L
  private val purchases = (targetRows - nativeRows + bundleSize - 1) / bundleSize
  require(purchases > 0)
  val available: Long = Math.addExact(nativeRows, Math.multiplyExact(purchases, bundleSize))
  private val observed = pool.withColumn("trade", from_json(
    when(col("table") === "trade", col("payload")), tradeSchema,
  )).withColumn("is_seed", coalesce(
    col("trade.t_st_id") === "CMPT" && col("trade.t_tt_id") === "TMB" &&
      col("trade.t_is_cash") === 1 && col("trade.t_qty") > 0 && col("trade.t_trade_price") > 0 &&
      col("trade.t_ca_id").isNotNull && col("trade.t_s_symb").isNotNull && col("trade.t_dts").isNotNull,
    lit(false),
  ).cast("long"))

  private val days = observed.groupBy("day").agg(
    count(lit(1)), sum("is_seed"), max("trade.t_id"),
  ).orderBy("day").collect()
  private val seedCount = days.map(_.getLong(2)).sum
  require(seedCount > 0L, "The augmented feed has no completed cash market buys for densification")
  private val originalMax = math.max(
    days.iterator.filterNot(_.isNullAt(3)).map(_.getLong(3)).max,
    initialTrades.agg(max("t_id")).head().getLong(0),
  )
  require(purchases <= Int.MaxValue.toLong - originalMax,
    s"Synthetic trade IDs exceed the 32-bit holding keys: $purchases purchases after $originalMax")

  println(s"=== Dense feed: $nativeRows original events, $purchases new cash purchases " +
    s"from $seedCount observed templates, $available total events ===")

  private val dayOffsets = {
    var rowsSeen = 0L
    var seedsSeen = 0L
    days.map { row =>
      val offsets = (row.getLong(0), rowsSeen, seedsSeen)
      rowsSeen += row.getLong(1)
      seedsSeen += row.getLong(2)
      offsets
    }.toSeq.toDF("day", "day_rows", "day_seeds")
  }
  private val perSeed = purchases / seedCount
  private val remainder = purchases % seedCount
  private val byDay = Window.partitionBy("day").orderBy("priority", "sequence", "payload")
  private val indexed = observed.join(broadcast(dayOffsets), Seq("day"))
    .withColumn("prior_seeds", col("day_seeds") + sum("is_seed")
      .over(byDay.rowsBetween(Window.unboundedPreceding, Window.currentRow)) - col("is_seed"))
    .withColumn("prior_purchases", col("prior_seeds") * perSeed + least(col("prior_seeds"), lit(remainder)))
    .withColumn("position", col("day_rows") + row_number().over(byDay) - 1 + col("prior_purchases") * bundleSize)
    .withColumn("copies", col("is_seed") * (lit(perSeed) + (col("prior_seeds") < remainder).cast("long")))
    .select("position", "table", "payload", "trade", "prior_purchases", "copies")
    .persist(StorageLevel.DISK_ONLY)

  def close(): Unit = indexed.unpersist()

  // Index only the original events. Expand purchases whose positions overlap
  // the current refresh so Spark never sorts or caches the full dense stream.
  def slice(start: Long, end: Long): DataFrame = {
    val native = indexed.filter(col("position") >= start && col("position") < end).select("table", "payload")
    val synthetic = indexed.filter(col("copies") > 0 && col("position") + col("copies") * bundleSize >= start &&
      col("position") + 1 < end)
      .withColumn("first_copy", greatest(lit(0L), expr(s"($start - position - 1) div $bundleSize")))
      .withColumn("last_copy", least(col("copies") - 1, expr(s"($end - position - 2) div $bundleSize")))
      .withColumn("copy", explode(sequence(col("first_copy"), col("last_copy"))))
      .withColumn("id", lit(originalMax + 1L) + col("prior_purchases") + col("copy"))
      .withColumn("trade_position", col("position") + 1 + col("copy") * bundleSize)
      .withColumn("event", explode(sequence(lit(0), lit(2))))
      .filter(col("trade_position") + col("event") >= start && col("trade_position") + col("event") < end)

    val timestamp = col("trade.t_dts")
    val dsn = unix_timestamp(timestamp).alias("cdc_dsn")
    val flag = lit("I").alias("cdc_flag")
    // DIGen's trade quantity range is inclusive. Hash the new ID for a stable
    // quantity draw and preserve the template's commission rate per share.
    val quantity = (pmod(xxhash64(col("id")), lit(9991L)) + 10).cast("int")
    val commission = bround(col("trade.t_comm") * quantity / col("trade.t_qty"), 2)
    val trade = col("trade").withField("t_id", col("id")).withField("cdc_flag", flag).withField("cdc_dsn", dsn)
      .withField("t_qty", quantity).withField("t_comm", commission)
    val holding = struct(flag, dsn, col("id").cast("int").alias("hh_h_t_id"),
      col("id").cast("int").alias("hh_t_id"), lit(0).alias("hh_before_qty"), quantity.alias("hh_after_qty"))
    val amount = -(quantity * col("trade.t_trade_price") +
      coalesce(col("trade.t_chrg"), lit(0.0)) + coalesce(commission, lit(0.0)))
    val description = concat(lit("Market Buy "), quantity, lit(" shares of "), col("trade.t_s_symb"))
    val cash = struct(flag, dsn, col("trade.t_ca_id").alias("ct_ca_id"), timestamp.alias("ct_dts"),
      bround(amount, 2).alias("ct_amt"), description.alias("ct_name"))
    native.unionByName(synthetic.select(
      element_at(array(lit("trade"), lit("holding_history"), lit("cash_transaction")), col("event") + 1).alias("table"),
      when(col("event") === 0, to_json(trade)).when(col("event") === 1, to_json(holding))
        .otherwise(to_json(cash)).alias("payload"),
    ))
  }
}
