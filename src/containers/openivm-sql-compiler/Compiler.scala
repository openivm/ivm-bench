package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.types.{DataType, StructField, StructType}
import org.openivm.spark.common.{PublicOutputNames, RefreshTypeCode, SparkRefreshRewriter}
import org.openivm.spark.compiler.{CompileRequest, LptsSparkDialect, SparkExpressionPrepass}
import scala.collection.JavaConverters._

/** Spark-only expressions (e.g. LOWER(TRIM(x))) reach native OpenIVM as
  * `__openivm_spark_expression('<marker id>', ...)` placeholders. Remote
  * engines cannot run those, so every emitted statement must be restored.
  *
  * MvDryCompile restores only its own rewritten statements: its `compiled`
  * program and initial load keep markers keyed by a random per-call token, and
  * the bridge holding them is discarded. Preparing the same query again
  * rebuilds the same marker ids under a chosen token, so the compiled SQL is
  * rebound to a token derived from the query. A later rewrite request can then
  * rebuild identical markers without any state from this process.
  */
private[commands] object BenchExpressionBridge {
  private val RandomMarker = "__openivm_(?:row_local_)?expr_([0-9a-f]{32})_".r
  private val Leftover     = "(?i)__openivm_spark_expression\\s*\\(|__openivm_(?:row_local_)?expr_".r

  def token(query: String): String =
    MessageDigest.getInstance("SHA-256").digest(query.getBytes(StandardCharsets.UTF_8))
      .map(b => f"${b & 0xff}%02x").mkString

  /** Rebinds dryCompile's random marker token; None when no marker exists. */
  def rebind(sqls: Seq[String], token: String): Option[Seq[String]] =
    sqls.flatMap(sql => RandomMarker.findAllMatchIn(sql).map(_.group(1))).distinct match {
      case Seq()    => None
      case Seq(old) => Some(sqls.map(_.replace(s"expr_${old}_", s"expr_${token}_")))
      case found    => throw new IllegalStateException(s"Expected one Spark expression marker token, found ${found.size}")
    }

  /** Same query text and analyzed plan MvDryCompile prepares. */
  def prepare(spark: SparkSession, query: String, token: String): SparkExpressionPrepass.Prepared = {
    val queryText = PublicOutputNames.plan(spark, query).fold(query)(_.physicalSql)
    SparkExpressionPrepass.prepare(
      queryText,
      spark.sessionState.conf.caseSensitiveAnalysis,
      Some(token),
      Some(spark.sql(queryText).queryExecution.analyzed)
    )
  }

  def requireRestored(name: String, sql: String): String = {
    if (Leftover.findFirstIn(sql).isDefined)
      throw new IllegalStateException(s"Unrestored Spark expression marker in OpenIVM output for $name")
    sql
  }
}

/** Compile against empty schemas; all data processing happens remotely. */
object BenchSqlCompiler {
  import BenchExpressionBridge._

  private val mapper = new ObjectMapper()
  private def schema(node: JsonNode): StructType = StructType(node.elements().asScala.map { field =>
    StructField(field.get("name").asText(), DataType.fromDDL(field.get("ddl_type").asText()), true)
  }.toSeq)
  private lazy val spark = SparkSession.builder().master("local[1]")
    .appName("openivm-sql-compiler").config("spark.ui.enabled", "false")
    .config("spark.sql.warehouse.dir", "/tmp/openivm-compiler-warehouse")
    .getOrCreate()

  private def createSources(in: JsonNode): Unit = {
    spark.sql("CREATE DATABASE IF NOT EXISTS openivm_compile")
    in.get("schemas").fields().asScala.foreach { entry =>
      val sourceSchema = schema(entry.getValue)
      val table = "openivm_compile.`" + entry.getKey.replace("`", "``") + "`"
      spark.sql(s"DROP TABLE IF EXISTS $table")
      spark.sql(s"CREATE TABLE $table (${sourceSchema.toDDL}) USING parquet")
    }
  }

  def run(input: String): String = synchronized {
    val in = mapper.readTree(input)
    val name = in.get("name").asText()
    val ident = TableIdentifier(name, Some("openivm_compile"))
    val out = mapper.createObjectNode()
    if (in.get("operation").asText() == "compile") {
      createSources(in)
      val query = in.get("query").asText()
      val result = MvDryCompile.dryCompile(spark, ident, query)
      val refreshType = result.classification.refreshType
      // A constant query (no sources) is STATIC: no program, loaded once.
      if (refreshType != RefreshTypeCode.Static &&
          result.compiled.sql.isEmpty && result.compiled.initialLoadSql.isEmpty) {
        val classified = s"$name (${result.classification.refreshTypeName}, reason=${result.classification.reason})"
        // dryCompile reports compile failures only as a classification.
        // Compile again so the harness keeps the native compiler's own error.
        val native = try {
          val (_, _, schemas, qualified) = MvCommandHelper.collectSourceSchemas(spark, query)
          OpenIvmCompilers.forSession(spark).compile(CompileRequest(name, query, schemas, qualified))
          None
        } catch { case scala.util.control.NonFatal(e) => Some(e) }
        throw native.fold(new IllegalStateException(s"OpenIVM compilation produced no SQL: $classified"))(e =>
          new IllegalStateException(s"OpenIVM compilation failed: $classified: ${e.getMessage}", e))
      }
      val bridgeToken = token(query)
      val rebound = rebind(Seq(result.compiled.sql, result.compiled.initialLoadSql), bridgeToken)
      val Seq(compiledSql, initialLoadSql) = rebound.getOrElse(Seq(result.compiled.sql, result.compiled.initialLoadSql))
      val initialSql =
        if (refreshType == RefreshTypeCode.FullRefresh || refreshType == RefreshTypeCode.Static ||
            initialLoadSql.isEmpty) query
        else {
          val translated = LptsSparkDialect.translate(initialLoadSql)
          rebound.fold(translated) { _ =>
            val markers = prepare(spark, query, bridgeToken).markers
            val restored = markers.restore(translated)
            markers.requireAllSeen(excludePublicationHaving = refreshType == RefreshTypeCode.AggregateHaving)
            restored
          }
        }
      out.put("refresh_type", refreshType)
      out.put("refresh_type_name", result.classification.refreshTypeName)
      out.put("classification_reason", result.classification.reason)
      out.put("compiled_sql", compiledSql)
      out.put("initial_sql", requireRestored(name, initialSql))
      if (rebound.isDefined) out.put("bridge_token", bridgeToken)
      out.set[JsonNode]("output_schema", mapper.readTree(result.outputSchema.json))
      if (refreshType == RefreshTypeCode.AggregateHaving) {
        val predicate = MvCommandHelper.extractHavingPredicateSql(spark.sql(query).queryExecution.analyzed)
          .getOrElse(throw new IllegalStateException("Missing HAVING predicate: " + name))
        out.put("having_predicate", predicate)
      }
    } else {
      val schemaColumns = in.get("schemas").fields().asScala.map { entry =>
        entry.getKey -> schema(entry.getValue).fieldNames.toSeq
      }.toMap
      val qualified = schemaColumns.keys.map(n => n -> s"openivm_compile.$n").toMap
      val versions = in.get("source_versions").fields().asScala
        .map(e => s"openivm_compile.${e.getKey}" -> e.getValue.asLong()).toMap
      val bridge = Option(in.get("bridge_token")).filterNot(_.isNull).map { bridgeToken =>
        createSources(in)
        prepare(spark, in.get("query").asText(), bridgeToken.asText())
      }
      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = in.get("compiled_sql").asText(), mvName = ident,
        mvLocation = "openivm-mv", viewLogicalName = name,
        sourceTempViews = Map.empty, viewDeltaPath = "openivm-view-delta",
        postProcess = sql => {
          val translated = LptsSparkDialect.translate(sql)
          bridge.fold(translated)(_.markers.restore(translated))
        },
        sourceSchemas = schemaColumns,
        sourceQualifiedNames = qualified, sourceSnapshotVersions = versions,
        mvVersionBeforeRefresh = Some(in.get("mv_version").asLong()))
      val statements = out.putArray("statements")
      rewritten.statements.foreach(s => statements.add(requireRestored(name, s)))
    }
    mapper.writeValueAsString(out)
  }
}
