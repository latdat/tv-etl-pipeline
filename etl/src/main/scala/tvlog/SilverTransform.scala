package tvlog

import org.apache.spark.sql.{SparkSession, SaveMode}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import java.util.Properties
import java.sql.{DriverManager, Timestamp}
import java.time.{LocalDate, LocalDateTime}
import java.time.format.DateTimeFormatter
import scala.util.Try

object SilverTransform {

  private def env(key: String): String =
    sys.env.getOrElse(key,
      throw new RuntimeException(s"[CONFIG ERROR] Missing env var: $key"))

  private def envOpt(key: String, default: String): String =
    sys.env.getOrElse(key, default)

  private lazy val s3Bucket   = envOpt("S3_BUCKET", "latdat-tv-etl-bucket")
  private lazy val bronzePath = s"s3a://$s3Bucket/bronze/logs"
  private lazy val silverPath = s"s3a://$s3Bucket/silver/fact_logs"
  private lazy val quarPath   = s"s3a://$s3Bucket/quarantine"

  // ── _SUCCESS marker helpers ────────────────────────────────────────────────
  private def checkSuccessMarker(spark: SparkSession, date: LocalDate): Boolean = {
    import org.apache.hadoop.fs.{FileSystem, Path}
    val partPath   = s"$bronzePath/year=${date.getYear}/month=${date.getMonthValue}/day=${date.getDayOfMonth}"
    val markerPath = s"$partPath/_SUCCESS"
    val fs         = FileSystem.get(new java.net.URI(partPath), spark.sparkContext.hadoopConfiguration)
    val exists     = fs.exists(new Path(markerPath))
    if (exists) println(s"[CHECK] _SUCCESS found: $markerPath")
    else        println(s"[FAIL]  _SUCCESS missing: $markerPath — skipping")
    exists
  }

  private def writeSuccessMarker(spark: SparkSession, path: String): Unit = {
    import org.apache.hadoop.fs.{FileSystem, Path}
    val fs  = FileSystem.get(new java.net.URI(path), spark.sparkContext.hadoopConfiguration)
    val out = fs.create(new Path(s"$path/_SUCCESS"))
    out.close()
    println(s"[SUCCESS] Marker written: $path/_SUCCESS")
  }

  // ── Redshift ───────────────────────────────────────────────────────────────
// SỬA — thêm ssl=true&sslfactory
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

  // [FIX 1] DELETE + INSERT thay ON CONFLICT
  private def auditSilver(runId: String, sourceFile: String, attempt: Int,
                           inputCount: Long, silverCount: Long, quarCount: Long,
                           startedAt: Timestamp, finishedAt: Timestamp,
                           durationSec: Int): Unit = withConn { c =>
    val rejRate = if (inputCount > 0)
      java.math.BigDecimal.valueOf(quarCount.toDouble / inputCount * 100)
        .setScale(2, java.math.RoundingMode.HALF_UP)
    else java.math.BigDecimal.ZERO

    val del = c.prepareStatement(
      "DELETE FROM audit.pipeline_runs WHERE source_file = ? AND layer = 'silver' AND attempt = ?"
    )
    del.setString(1, sourceFile); del.setInt(2, attempt)
    del.executeUpdate(); del.close()

    val ins = c.prepareStatement(
      """INSERT INTO audit.pipeline_runs
           (run_id, source_file, layer, attempt, status,
            input_count, output_count, rejected_count, rejection_rate,
            dq_passed, started_at, finished_at, duration_sec)
         VALUES (?, ?, 'silver', ?, 'DONE', ?, ?, ?, ?, true, ?, ?, ?)"""
    )
    ins.setString(1, runId);    ins.setString(2, sourceFile)
    ins.setInt(3, attempt);     ins.setLong(4, inputCount)
    ins.setLong(5, silverCount); ins.setLong(6, quarCount)
    ins.setBigDecimal(7, rejRate)
    ins.setTimestamp(8, startedAt); ins.setTimestamp(9, finishedAt)
    ins.setInt(10, durationSec)
    ins.executeUpdate(); ins.close()
  }

  def main(args: Array[String]): Unit = {
    if (args.length < 3) {
      println("Usage: SilverTransform <from_yyyyMMdd> <to_yyyyMMdd> <run_id> [attempt]")
      sys.exit(1)
    }

    val fmt     = DateTimeFormatter.ofPattern("yyyyMMdd")
    val fromD   = LocalDate.parse(args(0), fmt)
    val toD     = LocalDate.parse(args(1), fmt)
    val runId   = args(2)
    val attempt = if (args.length >= 4) args(3).toInt else 1

    val spark = SparkSession.builder()
      .appName("SilverTransform_V6")
      .master("local[*]")
      .config("spark.driver.memory",                           "18g")
      .config("spark.sql.adaptive.enabled",                    "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .config("spark.sql.parquet.compression.codec",           "snappy")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .config("spark.hadoop.fs.s3a.access.key",  env("AWS_ACCESS_KEY_ID"))
      .config("spark.hadoop.fs.s3a.secret.key",  env("AWS_SECRET_ACCESS_KEY"))
      .config("spark.hadoop.fs.s3a.endpoint",
              s"s3.${envOpt("AWS_REGION","ap-southeast-1")}.amazonaws.com")
      .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
      .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
      .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    val t0        = System.currentTimeMillis()
    val startedAt = Timestamp.valueOf(LocalDateTime.now())

    var cursor = fromD
    while (!cursor.isAfter(toD)) {
      val dateStr    = cursor.format(fmt)
      val sourceFile = s"silver_$dateStr"

      println(s"\n[SILVER] Processing $dateStr")

      if (!checkSuccessMarker(spark, cursor)) {
        println(s"[SKIP] $dateStr — no _SUCCESS marker")
      } else {
        val partPath =
          s"$bronzePath/year=${cursor.getYear}/month=${cursor.getMonthValue}/day=${cursor.getDayOfMonth}"

        val taggedDF = spark.read.parquet(partPath).cache()

        // 1 Spark action duy nhất
        val counts = taggedDF.agg(
          count(lit(1)).alias("total"),
          sum(when(col("is_valid"),  1).otherwise(0)).alias("silver_count"),
          sum(when(!col("is_valid"), 1).otherwise(0)).alias("quar_count")
        ).collect()(0)

        val totalCount  = counts.getAs[Long]("total")
        val silverCount = Option(counts.getAs[Long]("silver_count")).getOrElse(0L)
        val quarCount   = Option(counts.getAs[Long]("quar_count")).getOrElse(0L)

        println(s"[SILVER] $dateStr | total=$totalCount valid=$silverCount rejected=$quarCount")

        val silverPartPath =
          s"$silverPath/year=${cursor.getYear}/month=${cursor.getMonthValue}/day=${cursor.getDayOfMonth}" 
 
        // Ghi Silver — valid rows only
        taggedDF
          .filter(col("is_valid"))
          .drop("is_valid", "error_message")
          .write
          .mode(SaveMode.Overwrite)
          .parquet(silverPartPath)

        // Ghi _SUCCESS marker cho Silver partition
        writeSuccessMarker(spark, silverPartPath)

        // Ghi Quarantine — invalid rows
        if (quarCount > 0) {
          taggedDF
            .filter(!col("is_valid"))
            .withColumn("quarantined_at", current_timestamp())
            .withColumn("run_id_silver",  lit(runId))
            .write
            .mode(SaveMode.Append)
            .partitionBy("event_date")
            .parquet(s"$quarPath/")
        }

        taggedDF.unpersist()

        val finishedAt  = Timestamp.valueOf(LocalDateTime.now())
        val durationSec = ((System.currentTimeMillis() - t0) / 1000).toInt
        auditSilver(runId, sourceFile, attempt,
                    totalCount, silverCount, quarCount,
                    startedAt, finishedAt, durationSec)

        println(s"[DONE] $dateStr | Silver → $silverPartPath")
      }
      cursor = cursor.plusDays(1)
    }

    spark.stop()
    println(s"\n[SILVER COMPLETE] ${(System.currentTimeMillis()-t0)/1000}s")
  }
}