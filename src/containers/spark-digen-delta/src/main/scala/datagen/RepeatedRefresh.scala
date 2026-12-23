package datagen

import java.io.{File, PrintWriter}
import org.apache.spark.sql.{DataFrame, Row, SparkSession, Column}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import java.time.LocalDate
import org.apache.spark.sql.types._
import org.apache.spark.storage.StorageLevel
import scala.collection.JavaConverters._
import scala.collection.mutable

/** Partition one ordered stream and optionally add independent synthetic trades.
  * Within a native day, parents (customers/accounts/trades) precede children.
  * CDC sequence order within each source is retained even across refresh cuts.
  */
class RepeatedRefresh(
    spark: SparkSession, deltaPath: String, augmented: Boolean,
    horizon: Int, refreshCount: Int, refreshPct: BigDecimal,
    rates: Seq[BigDecimal] = Seq.empty, dense: Boolean = false,
) {
  require(refreshCount >= 1 && refreshPct > 0 && (!dense || augmented))
  private val workload = if (dense) "databricks-dense" else if (augmented) "databricks" else "standard"
  require(rates.distinct.size == rates.size && rates.forall(_ > 0) &&
    (rates.isEmpty || rates.contains(refreshPct)))
  private val planFile = new File(deltaPath, if (rates.isEmpty) "refresh-plan.json" else "refresh-group.json")
  private val initial = mutable.LinkedHashMap.empty[String, DataFrame]
  private val streams = mutable.ArrayBuffer.empty[DataFrame]
  private val schemas = mutable.LinkedHashMap.empty[String, StructType]
  private val priorities = Map(
    "customer" -> 0, "account" -> 1, "batch_date" -> 2, "prospect" -> 3,
    "trade" -> 4, "holding_history" -> 5, "cash_transaction" -> 6,
    "watch_history" -> 7, "daily_market" -> 8,
  )
  // Category B starts empty; time is not loaded by any benchmark engine.
  private val unloadedInitial = Set("account", "customer", "batch_date", "time")
  private val nativeStartDate = LocalDate.parse("2017-07-08")
  private val nativeStart = java.time.temporal.ChronoUnit.DAYS.between(
    TpcdiToDelta.AugmentedStart, nativeStartDate,
  )

  def add(df: DataFrame, table: String, batch: Int): Unit = {
    if (batch == 1) {
      initial(table) = if (table == "audit") df.filter(col("batchid") <= 3) else df
    } else if (augmented) {
      addStream(df, table, datediff(
        to_date(from_unixtime(col("cdc_dsn"))), lit(TpcdiToDelta.AugmentedStart.toString),
      ))
    } else addNative(df, table, batch)
  }

  def addNative(df: DataFrame, table: String, batch: Int): Unit = {
    // The CRM models use epoch seconds for action timestamps, while native
    // CDC files carry sequence IDs. Preserve the original sequence for cuts;
    // give each key's actions their native day and within-day order in payloads.
    val date = nativeStartDate.plusDays(batch - 2L).toString
    val crmTimestamp = if (Set("customer", "account")(table)) {
      val key = if (table == "customer") "customerid" else "accountid"
      Some(unix_timestamp(lit(date).cast(TimestampType)) +
        row_number().over(Window.partitionBy(key).orderBy("cdc_dsn")) - 1)
    } else None
    val eventColumn = Map("trade" -> "t_dts", "cash_transaction" -> "ct_dts",
      "watch_history" -> "w_dts", "daily_market" -> "dm_date").get(table)
    val timestamp = crmTimestamp.orElse {
      if (augmented) Some(eventColumn.map(c => unix_timestamp(col(c)))
        .getOrElse(unix_timestamp(lit(date).cast(TimestampType)))) else None
    }
    addStream(df, table, lit((if (augmented) nativeStart else 0L) + batch - 2), timestamp)
  }

  private def addStream(
      df: DataFrame, table: String, day: Column, cdcTimestamp: Option[Column] = None,
  ): Unit = {
    require(priorities.contains(table), s"unexpected incremental table: $table")
    schemas.get(table).foreach(schema => require(schema.fields.map(f => (f.name, f.dataType)).toSeq ==
      df.schema.fields.map(f => (f.name, f.dataType)).toSeq, s"schema changed for $table"))
    schemas(table) = df.schema
    val sequence = if (df.columns.contains("cdc_dsn")) col("cdc_dsn").cast(LongType) else lit(0L)
    val payloadColumns = df.columns.map { name =>
      if (name == "cdc_dsn" && cdcTimestamp.nonEmpty) cdcTimestamp.get.cast(LongType).alias(name)
      else col(name)
    }
    streams += df.select(
      day.cast(LongType).alias("day"), lit(priorities(table)).alias("priority"),
      sequence.alias("sequence"), lit(table).alias("table"),
      to_json(struct(payloadColumns: _*)).alias("payload"),
    )
  }

  private def save(df: DataFrame, batch: Int, table: String, root: String = deltaPath): Unit = {
    val path = if (table == "audit" && batch == 1) s"$root/audit"
      else s"$root/batch$batch/$table"
    df.write.format("delta").option("delta.enableChangeDataFeed", "true")
      .mode("overwrite").save(path)
  }

  private def manifest(file: File, value: Any): Unit = {
    val mapper = new com.fasterxml.jackson.databind.ObjectMapper()
    mapper.registerModule(com.fasterxml.jackson.module.scala.DefaultScalaModule)
    file.getParentFile.mkdirs()
    val writer = new PrintWriter(file)
    try writer.println(mapper.writeValueAsString(value)) finally writer.close()
  }

  def write(): Unit = {
    if (planFile.isFile) {
      val mapper = new com.fasterxml.jackson.databind.ObjectMapper()
      val plan = mapper.readTree(planFile)
      if (plan.get("status").asText() == "ready") {
        require(plan.get("workload").asText() == workload &&
          plan.get("refresh_count").asInt() == refreshCount &&
          (if (rates.isEmpty) BigDecimal(plan.get("refresh_pct").asText()) == refreshPct
           else plan.path("refresh_rates").elements().asScala.map(rate => BigDecimal(rate.asText())).toSeq == rates.sorted),
          "refresh configuration changed; use a fresh DELTA_PATH")
        // DuckLake loads physical Parquet files, so Delta overwrite would
        // leave old inactive files readable as duplicate rows. Reuse the
        // complete immutable payload instead of writing another version.
        println("=== SKIP: repeated refresh payload already complete ===")
        return
      }
    }
    require(!new File(deltaPath, "batch1").exists(),
      "incomplete or different generated payload exists; use a fresh DELTA_PATH")
    val initialCounts = initial.toSeq.map { case (table, df) =>
      table -> (if (unloadedInitial(table)) 0L else df.count())
    }.toMap
    val initialRows = initialCounts.values.sum
    val schedules = (if (rates.isEmpty) Seq(refreshPct) else rates.sorted).map { pct =>
      val budgets = RepeatedRefresh.budgets(initialRows, refreshCount, pct)
      (pct, budgets, budgets.foldLeft(0L)(Math.addExact))
    }
    require(streams.nonEmpty, "generator produced no incremental tables")
    val pool = streams.reduce(_.union(_)).persist(StorageLevel.DISK_ONLY)
    var denseFeed: Option[DenseTradeFeed] = None
    try {
      val nativeRows = pool.count()
      // The reference stream was sized for the 20% arm. Its density determines
      // which original trades occur in a slice, even in a 1%-only rerun.
      val target = if (dense) RepeatedRefresh.denseTarget(initialRows, refreshCount, schedules.map(_._3).max)
                   else schedules.map(_._3).max
      if (dense && nativeRows < target) {
        denseFeed = Some(new DenseTradeFeed(spark, pool, initial("trade"), schemas("trade"), nativeRows, target))
      }
      val available = denseFeed.fold(nativeRows)(_.available)
      val base = Map[String, Any](
        "workload" -> workload,
        "refresh_count" -> refreshCount,
        "refresh_rates" -> rates.sorted.map(RepeatedRefresh.rateLabel),
        "generator_incremental_batches" -> horizon,
        "initial_rows" -> initialRows, "initial_tables" -> initialCounts,
        "available_insert_rows" -> available,
      ) ++ (if (dense) Map("original_event_rows" -> nativeRows, "synthetic_event_rows" -> (available - nativeRows))
            else Map.empty)
      def planInfo(pct: BigDecimal, needed: Long): Map[String, Any] = base ++ Map(
        "refresh_pct" -> RepeatedRefresh.rateLabel(pct),
        "growth_target" -> (BigDecimal(1) + pct / 100).pow(refreshCount).toString,
        "required_insert_rows" -> needed,
      )
      val (ready, missing) = schedules.partition(_._3 <= available)
      val estimates = if (missing.isEmpty) Map.empty[BigDecimal, Int] else {
        val nativeRows = pool.filter(col("day") >= (if (augmented) nativeStart else 0L)).count()
        require(nativeRows > 0, "generator produced no native incremental rows")
        missing.map { case (pct, _, needed) =>
          val extra = (BigDecimal(needed - available) * horizon / nativeRows)
            .setScale(0, BigDecimal.RoundingMode.CEILING).bigDecimal.intValueExact() + 1
          pct -> (horizon + extra)
        }.toMap
      }
      val extendable = estimates.filter { case (_, days) => days <= RepeatedRefresh.MaxNativeHorizon }
      if ((rates.isEmpty && missing.nonEmpty) || extendable.nonEmpty) {
        val next = if (rates.isEmpty) estimates(refreshPct) else extendable.values.max
        val sizing = if (rates.isEmpty) planInfo(refreshPct, schedules.head._3)
          else base + ("required_insert_rows" -> missing.filter(row => extendable.contains(row._1)).map(_._3).max)
        manifest(planFile, sizing ++ Map("status" -> "needs_more_data", "next_horizon" -> next))
        println(s"=== Reservoir insufficient: $available rows available, extending native horizon to $next ===")
        return
      }
      val unavailable = missing.map { case (pct, _, needed) =>
        val label = RepeatedRefresh.rateLabel(pct)
        val estimate = estimates(pct)
        val reason = s"$label% over $refreshCount refreshes requires $needed inserts. " +
          s"The measured reservoir has $available; the estimated $estimate native days exceed " +
          s"the ${RepeatedRefresh.MaxNativeHorizon}-day generator limit."
        println(s"=== Unavailable refresh schedule: $reason ===")
        label -> reason
      }.toMap
      if (ready.isEmpty) {
        manifest(planFile, base ++ Map("status" -> "ready", "unavailable_rates" -> unavailable))
        return
      }
      val ranked = if (denseFeed.isDefined) None else {
        // Distributed 64-bit positions; no single-partition row_number window.
        val sorted = pool.orderBy("day", "priority", "sequence", "payload")
        val rankSchema = StructType(pool.schema.fields :+ StructField("position", LongType, false))
        Some(spark.createDataFrame(
          sorted.rdd.zipWithIndex().map { case (row, index) => Row.fromSeq(row.toSeq :+ index) }, rankSchema,
        ).persist(StorageLevel.DISK_ONLY))
      }
      try {
        ranked.foreach(_.count())
        initial.foreach { case (table, df) => save(df, 1, table) }
        def readSlice(start: Long, end: Long): DataFrame = denseFeed match {
          case Some(feed) => feed.slice(start, end).persist(StorageLevel.DISK_ONLY)
          case None => ranked.get.filter(col("position") >= start && col("position") < end)
        }
        ready.foreach { case (pct, budgets, needed) =>
          val root = if (rates.isEmpty) deltaPath else s"$deltaPath/rate-${RepeatedRefresh.rateLabel(pct)}"
          val rounds = writeRounds(readSlice, budgets, initialCounts, root)
          manifest(new File(root, "refresh-plan.json"),
            planInfo(pct, needed) ++ Map("status" -> "ready", "rounds" -> rounds))
        }
        if (rates.nonEmpty) {
          manifest(planFile, base ++ Map("status" -> "ready", "unavailable_rates" -> unavailable))
        }
      } finally ranked.foreach(_.unpersist())
    } finally {
      denseFeed.foreach(_.close())
      pool.unpersist()
    }
  }

  private def writeRounds(
      readSlice: (Long, Long) => DataFrame, budgets: Seq[Long], initialCounts: Map[String, Long], root: String,
  ): Seq[Map[String, Any]] = {
    var current = initialCounts
    var offset = 0L
    budgets.zipWithIndex.map { case (budget, index) =>
      val slice = readSlice(offset, offset + budget)
      val inserts = try {
        val counts = slice.groupBy("table").count().collect()
          .map(row => row.getString(0) -> row.getLong(1)).toMap
        require(counts.values.sum == budget, s"Refresh ${index + 1} expected $budget rows but got ${counts.values.sum}")
        schemas.foreach { case (table, schema) =>
          val rows = slice.filter(col("table") === table)
            .select(from_json(col("payload"), schema).alias("row")).select("row.*")
          // Empty tables are required by cloud loaders for every payload.
          save(rows, index + 2, table, root)
        }
        counts
      } finally {
        if (dense) slice.unpersist()
      }
      val before = current
      current = (initialCounts.keySet ++ schemas.keySet).map { table =>
        table -> (current.getOrElse(table, 0L) + inserts.getOrElse(table, 0L))
      }.toMap
      val tables = current.keys.toSeq.sorted.map { table =>
        val counts = Map(
          "initial_rows" -> initialCounts.getOrElse(table, 0L),
          "before_rows" -> before.getOrElse(table, 0L),
          "inserted_rows" -> inserts.getOrElse(table, 0L),
          "resulting_rows" -> current(table),
        )
        println(s"[refresh] round=${index + 1} table=$table initial=${counts("initial_rows")} " +
          s"before=${counts("before_rows")} inserted=${counts("inserted_rows")} resulting=${counts("resulting_rows")}")
        table -> counts
      }.toMap
      offset += budget
      Map[String, Any]("round" -> (index + 1), "batch_num" -> (index + 2),
        "before_rows" -> before.values.sum, "inserted_rows" -> budget,
        "resulting_rows" -> current.values.sum, "tables" -> tables)
    }
  }
}

object RepeatedRefresh {
  val MaxNativeHorizon = 1200

  def denseTarget(initialRows: Long, refreshCount: Int, requested: Long): Long =
    math.max(requested, budgets(initialRows, refreshCount, BigDecimal(20)).foldLeft(0L)(Math.addExact))

  def rateLabel(pct: BigDecimal): String = pct.bigDecimal.stripTrailingZeros().toPlainString

  /** Round up to whole rows once per refresh, then compound actual source rows.
    * Static tables contribute to the denominator and never receive inserts.
    */
  def budgets(initialRows: Long, refreshCount: Int, pct: BigDecimal): Seq[Long] = {
    require(initialRows > 0 && refreshCount >= 1 && pct > 0)
    var current = initialRows
    (1 to refreshCount).map { _ =>
      val insert = (BigDecimal(current) * pct / 100)
        .setScale(0, BigDecimal.RoundingMode.CEILING).bigDecimal.longValueExact()
      current = Math.addExact(current, insert)
      insert
    }
  }
}
