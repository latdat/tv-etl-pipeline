package tvlog

import org.apache.spark.sql.{SparkSession, SaveMode}
import org.apache.spark.sql.functions._
import java.util.Properties
import java.sql.{DriverManager, Timestamp}
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import scala.util.Try

object GoldAggregate {

  private def env(key: String): String =
    sys.env.getOrElse(key,
      throw new RuntimeException(s"[CONFIG ERROR] Missing env var: $key"))

  private def envOpt(key: String, default: String): String =
    sys.env.getOrElse(key, default)

  private lazy val s3Bucket    = envOpt("S3_BUCKET", "tv-etl-bucket")
  private lazy val silverPath  = s"s3a://$s3Bucket/silver/fact_logs"
  private lazy val goldSummary = s"s3a://$s3Bucket/gold/daily_summary"
  private lazy val goldRFM     = s"s3a://$s3Bucket/gold/rfm_segments"

  private lazy val redshiftUrl =
    s"jdbc:postgresql://${env("REDSHIFT_HOST")}:5439/${envOpt("REDSHIFT_DB","dev")}?ssl=true&sslfactory=org.postgresql.ssl.NonValidatingFactory"

  private lazy val redshiftProps = {
    val p = new Properties()
    p.put("user",       env("REDSHIFT_USER"))
    p.put("password",   env("REDSHIFT_PASSWORD"))
    p.put("driver",     "org.postgresql.Driver")
    p.put("stringtype", "unspecified")
    p
  }

  private def withConn[T](f: java.sql.Connection => T): T = {
    val c = DriverManager.getConnection(redshiftUrl, redshiftProps)
    try f(c) finally Try(c.close())
  }

  // ── Watermark — chỉ process partitions mới hơn lần chạy cuối ──────────────
  // Dùng finished_at (không phải partition_date — không có trong schema)
  private def getWatermark: String = withConn { c =>
    val query =
      """(SELECT COALESCE(MAX(finished_at::DATE), '2022-03-31') AS last_date
           FROM audit.pipeline_runs
          WHERE layer = 'gold' AND status = 'DONE') t"""
    val rs = c.createStatement().executeQuery(s"SELECT last_date FROM $query")
    if (rs.next()) rs.getString("last_date") else "2022-03-31"
  }

  private def auditGold(runId: String, rowCount: Long,
                         startedAt: Timestamp, finishedAt: Timestamp,
                         durationSec: Int): Unit = withConn { c =>
    val del = c.prepareStatement(
      "DELETE FROM audit.pipeline_runs WHERE source_file = ? AND layer = 'gold' AND attempt = 1"
    )
    del.setString(1, s"gold_$runId"); del.executeUpdate(); del.close()

    val ins = c.prepareStatement(
      """INSERT INTO audit.pipeline_runs
           (run_id, source_file, layer, attempt, status,
            output_count, dq_passed, started_at, finished_at, duration_sec)
         VALUES (?, ?, 'gold', 1, 'DONE', ?, true, ?, ?, ?)"""
    )
    ins.setString(1, runId); ins.setString(2, s"gold_$runId")
    ins.setLong(3, rowCount)
    ins.setTimestamp(4, startedAt); ins.setTimestamp(5, finishedAt)
    ins.setInt(6, durationSec)
    ins.executeUpdate(); ins.close()
  }

  def main(args: Array[String]): Unit = {
    val runId = if (args.length >= 1) args(0)
                else java.util.UUID.randomUUID().toString

    val spark = SparkSession.builder()
      .appName("GoldAggregate_V6")
      .master("local[*]")
      .config("spark.driver.memory",                           "16g")
      .config("spark.sql.adaptive.enabled",                    "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .config("spark.sql.parquet.compression.codec",           "snappy")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .config("spark.hadoop.fs.s3a.access.key",  env("AWS_ACCESS_KEY_ID"))
      .config("spark.hadoop.fs.s3a.secret.key",  env("AWS_SECRET_ACCESS_KEY"))
      .config("spark.hadoop.fs.s3a.endpoint",
              s"s3.${envOpt("AWS_REGION","ap-southeast-1")}.amazonaws.com")
      .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    val t0        = System.currentTimeMillis()
    val startedAt = Timestamp.valueOf(LocalDateTime.now())

    // ── Watermark — chỉ lấy data mới hơn lần chạy Gold cuối ─────────────────
    val watermark = getWatermark
    println(s"[GOLD] run_id=$runId | watermark=$watermark")
    println(s"[GOLD] Reading Silver: $silverPath (after $watermark)")

    val silverDF = spark.read.parquet(silverPath)
      .filter(col("event_date") > lit(watermark))
      .cache()

    val totalRows = silverDF.count()
    println(s"[GOLD] Rows to process: $totalRows")

    if (totalRows == 0) {
      println("[GOLD] No new data since last run — exiting")
      spark.stop()
      return
    }

    // ── Gold 1: Daily Summary ─────────────────────────────────────────────────
    println("[GOLD] Computing daily_summary...")
    val dailySummary = silverDF
      .groupBy("event_date", "app_name")
      .agg(
        count(lit(1)).alias("session_count"),
        countDistinct("contract_id").alias("unique_contracts"),
        sum("total_duration_sec").alias("total_duration_sec"),
        avg("total_duration_sec").alias("avg_duration_sec"),
        max("total_duration_sec").alias("max_duration_sec")
      )
      .withColumn("year",  year(col("event_date")))
      .withColumn("month", month(col("event_date")))

    dailySummary.write
      .mode(SaveMode.Overwrite)
      .partitionBy("year", "month")
      .parquet(goldSummary)

    println(s"[GOLD] daily_summary written → $goldSummary")

    // ── Gold 2: RFM Segments ──────────────────────────────────────────────────
    // Tính trên toàn bộ Silver (không filter watermark) để RFM chính xác
    println("[GOLD] Computing RFM segments...")
    val refDate = "2022-04-30"

    val fullSilverDF = spark.read.parquet(silverPath)

    val rfm = fullSilverDF
      .groupBy("contract_id")
      .agg(
        datediff(lit(refDate), max("event_date")).alias("recency"),
        countDistinct("event_date").alias("frequency"),
        sum("total_duration_sec").alias("monetary")
      )
      .withColumn("segment",
        when(col("recency") <= 7  && col("frequency") >= 15, "Champion")
        .when(col("recency") <= 14 && col("frequency") >= 10, "Loyal")
        .when(col("recency") <= 30 && col("frequency") <= 3,  "New User")
        .when(col("recency") > 20  && col("frequency") >= 5,  "At Risk")
        .otherwise("Others")
      )

    rfm.write
      .mode(SaveMode.Overwrite)
      .parquet(goldRFM)

    println(s"[GOLD] rfm_segments written → $goldRFM")

    // ── RFM stats ─────────────────────────────────────────────────────────────
    rfm.groupBy("segment")
      .agg(count(lit(1)).alias("contract_count"))
      .orderBy(col("contract_count").desc)
      .show(truncate = false)

    silverDF.unpersist()

    val finishedAt  = Timestamp.valueOf(LocalDateTime.now())
    val durationSec = ((System.currentTimeMillis() - t0) / 1000).toInt
    auditGold(runId, totalRows, startedAt, finishedAt, durationSec)

    println(s"\n[GOLD DONE] run_id=$runId | ${durationSec}s")
    spark.stop()
  }
}