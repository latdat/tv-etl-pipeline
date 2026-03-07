package tvlog

import org.apache.spark.sql.{SparkSession, SaveMode}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.storage.StorageLevel
import java.util.Properties
import java.sql.{DriverManager, Timestamp}
import java.time.{LocalDate, LocalDateTime}
import java.time.format.DateTimeFormatter
import java.time.temporal.ChronoUnit
import scala.util.Try

object TiviLogETL {

  // ── Giải thích:   ────────────────────────────────────────────────────────────
  private def env(key: String): String =
    sys.env.getOrElse(key,
      throw new RuntimeException(s"[CONFIG ERROR] Missing required env var: $key"))

  private def envOpt(key: String, default: String): String =
    sys.env.getOrElse(key, default)

  // ── Redshift connection ────────────────────────────────────────────────────
  private lazy val redshiftUrl: String = {
    val host = env("REDSHIFT_HOST")
    val db   = envOpt("REDSHIFT_DB", "dev")
    s"jdbc:postgresql://$host:5439/$db"
  }

  private lazy val redshiftProps: Properties = {
    val p = new Properties()
    p.put("user",          env("REDSHIFT_USER"))
    p.put("password",      env("REDSHIFT_PASSWORD"))
    p.put("driver",        "org.postgresql.Driver")
    p.put("stringtype",    "unspecified")
    p.put("socketTimeout", "300")
    p
  }

  // ── S3 paths ───────────────────────────────────────────────────────────────
  private lazy val s3Bucket: String   = envOpt("S3_BUCKET", "tv-etl-bucket")
  private lazy val bronzePath: String = s"s3a://$s3Bucket/bronze/logs"

  // ── Date range helpers ─────────────────────────────────────────────────────
  def datePaths(baseDir: String, from: String, to: String): Seq[String] = {
    val fmt = DateTimeFormatter.ofPattern("yyyyMMdd")
    val f   = LocalDate.parse(from, fmt)
    val t   = LocalDate.parse(to,   fmt)
    require(!f.isAfter(t), s"from ($from) must be <= to ($to)")
    (0 to ChronoUnit.DAYS.between(f, t).toInt)
      .map(d => s"$baseDir/${f.plusDays(d).format(fmt)}.json")
  }

  // ── Redshift connection wrapper ────────────────────────────────────────────
  private def withConn[T](f: java.sql.Connection => T): T = {
    val c = DriverManager.getConnection(redshiftUrl, redshiftProps)
    try f(c) finally Try(c.close())
  }

  // ── _SUCCESS marker — ghi per date partition ───────────────────────────────
  // Tại sao per partition: SilverTransform xử lý từng ngày riêng biệt.
  // Nếu job crash giữa chừng, chỉ các ngày đã write xong mới có marker.
  // marksuccessfuljobs=false ở SparkSession để ta kiểm soát hoàn toàn.
  private def writeSuccessMarkers(spark: SparkSession, dates: Seq[LocalDate]): Unit = {
    import org.apache.hadoop.fs.{FileSystem, Path}
    val conf = spark.sparkContext.hadoopConfiguration
    dates.foreach { d =>
      val partPath =
        s"$bronzePath/year=${d.getYear}/month=${d.getMonthValue}/day=${d.getDayOfMonth}"
      val fs  = FileSystem.get(new java.net.URI(partPath), conf)
      val out = fs.create(new Path(s"$partPath/_SUCCESS"))
      out.close()
      println(s"[SUCCESS] Marker written: $partPath/_SUCCESS")
    }
  }

  // ── Audit: INSERT khi bắt đầu ─────────────────────────────────────────────
    private def auditStart(runId: String, sourceFile: String, attempt: Int,
                            startedAt: Timestamp): Unit = withConn { c =>
    // Redshift không hỗ trợ ON CONFLICT — dùng DELETE + INSERT thay thế
    val del = c.prepareStatement(
        "DELETE FROM audit.pipeline_runs WHERE source_file = ? AND layer = 'bronze' AND attempt = ?"
    )
    del.setString(1, sourceFile); del.setInt(2, attempt)
    del.executeUpdate(); del.close()

    val ins = c.prepareStatement(
        """INSERT INTO audit.pipeline_runs
            (run_id, source_file, layer, attempt, status, started_at)
        VALUES (?, ?, 'bronze', ?, 'RUNNING', ?)"""
    )
    ins.setString(1, runId); ins.setString(2, sourceFile)
    ins.setInt(3, attempt);  ins.setTimestamp(4, startedAt)
    ins.executeUpdate(); ins.close()
    }

  // ── Audit: UPDATE khi DONE ─────────────────────────────────────────────────
  private def auditDone(runId: String, sourceFile: String, attempt: Int,
                         inputCount: Long, outputCount: Long, rejectedCount: Long,
                         finishedAt: Timestamp, durationSec: Int): Unit = withConn { c =>
    val rejRate = if (inputCount > 0)
      java.math.BigDecimal.valueOf(rejectedCount.toDouble / inputCount * 100)
        .setScale(2, java.math.RoundingMode.HALF_UP)
    else java.math.BigDecimal.ZERO
    val ps = c.prepareStatement(
      """UPDATE audit.pipeline_runs
           SET status         = 'DONE',
               input_count    = ?,
               output_count   = ?,
               rejected_count = ?,
               rejection_rate = ?,
               dq_passed      = true,
               finished_at    = ?,
               duration_sec   = ?
         WHERE source_file = ? AND layer = 'bronze' AND attempt = ?"""
    )
    ps.setLong(1, inputCount);   ps.setLong(2, outputCount)
    ps.setLong(3, rejectedCount); ps.setBigDecimal(4, rejRate)
    ps.setTimestamp(5, finishedAt); ps.setInt(6, durationSec)
    ps.setString(7, sourceFile);  ps.setInt(8, attempt)
    ps.executeUpdate(); ps.close()
  }

  // ── Audit: UPDATE khi FAILED ───────────────────────────────────────────────
  private def auditFail(sourceFile: String, attempt: Int,
                         finishedAt: Timestamp, error: String): Unit = withConn { c =>
    val ps = c.prepareStatement(
      """UPDATE audit.pipeline_runs
           SET status       = 'FAILED',
               finished_at  = ?,
               error_detail = ?
         WHERE source_file = ? AND layer = 'bronze' AND attempt = ?"""
    )
    ps.setTimestamp(1, finishedAt); ps.setString(2, error.take(2000))
    ps.setString(3, sourceFile);    ps.setInt(4, attempt)
    ps.executeUpdate(); ps.close()
  }

  // ── main ───────────────────────────────────────────────────────────────────
  def main(args: Array[String]): Unit = {

    val dateRe = "^\\d{8}$".r

    val (paths, outType, attempt) = args.length match {
      case n if n >= 4 && dateRe.findFirstIn(args(1)).isDefined =>
        val ps = datePaths(args(0), args(1), args(2))
        println(s"[CONFIG] Date range: ${args(1)} -> ${args(2)} (${ps.size} days)")
        (ps, args(3).toUpperCase, if (n >= 5) args(4).toInt else 1)
      case n if n >= 2 =>
        println(s"[CONFIG] Single file: ${args(0)}")
        (Seq(args(0)), args(1).toUpperCase, if (n >= 3) args(2).toInt else 1)
      case _ =>
        println("Usage: TiviLogETL <base_dir> <from_yyyyMMdd> <to_yyyyMMdd> BRONZE [attempt]")
        sys.exit(1)
    }

    require(outType == "BRONZE",
      s"[CONFIG ERROR] TiviLogETL V6 only supports outType=BRONZE, got: $outType")

    val runId          = java.util.UUID.randomUUID().toString
    val fmt            = DateTimeFormatter.ofPattern("yyyyMMdd")
    val sortedD        = paths.map(p => p.split("/").last.split("\\.")(0)).sorted
    val sourceFile     = s"bronze_${sortedD.head}_${sortedD.last}"
    val processedDates = sortedD.map(d => LocalDate.parse(d, fmt))

    val spark = SparkSession.builder()
      .appName("TiviLogETL_Bronze_V6")
      .master("local[*]")
      .config("spark.driver.memory",                                    "20g")
      .config("spark.driver.memoryOverhead",                            "2g")
      .config("spark.driver.maxResultSize",                             "4g")
      .config("spark.memory.offHeap.enabled",                           "true")
      .config("spark.memory.offHeap.size",                              "4g")
      .config("spark.sql.shuffle.partitions",                           "52")
      .config("spark.default.parallelism",                              "52")
      .config("spark.sql.parquet.compression.codec",                    "snappy")
      .config("spark.sql.parquet.filterPushdown",                       "true")
      .config("spark.sql.parquet.mergeSchema",                          "false")
      .config("spark.sql.parquet.enableVectorizedReader",               "true")
      .config("spark.sql.adaptive.enabled",                             "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled",          "true")
      .config("spark.sql.adaptive.skewJoin.enabled",                    "true")
      .config("spark.sql.adaptive.advisoryPartitionSizeInBytes",        "64m")
      .config("spark.sql.adaptive.coalescePartitions.minPartitionSize", "16m")
      .config("spark.sql.files.maxPartitionBytes",                      "256m")
      .config("spark.sql.files.openCostInBytes",                        "8m")
      .config("spark.sql.files.ignoreMissingFiles",                     "true")
      .config("spark.serializer",                                       "org.apache.spark.serializer.KryoSerializer")
      .config("spark.kryoserializer.buffer.max",                        "512m")
      .config("spark.network.timeout",                                  "800s")
      .config("spark.executor.heartbeatInterval",                       "60s")
      // S3A — credentials từ env vars
      .config("spark.hadoop.fs.s3a.access.key",
              env("AWS_ACCESS_KEY_ID"))
      .config("spark.hadoop.fs.s3a.secret.key",
              env("AWS_SECRET_ACCESS_KEY"))
      .config("spark.hadoop.fs.s3a.endpoint",
              s"s3.${envOpt("AWS_REGION", "ap-southeast-1")}.amazonaws.com")
      .config("spark.hadoop.fs.s3a.impl",
              "org.apache.hadoop.fs.s3a.S3AFileSystem")
      .config("spark.hadoop.fs.s3a.fast.upload",                       "true")
      .config("spark.hadoop.fs.s3a.path.style.access",                 "false")
      // Tắt Spark tự ghi _SUCCESS — ta ghi thủ công sau STEP 3
      .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    val t0        = System.currentTimeMillis()
    val startedAt = Timestamp.valueOf(LocalDateTime.now())
    def elapsed   = f"${(System.currentTimeMillis() - t0) / 1000.0}%.1fs"

    println(s"[START] run_id=$runId | sourceFile=$sourceFile | attempt=$attempt | ${paths.size} files")

    auditStart(runId, sourceFile, attempt, startedAt)

    try {

      // ── STEP 1: Đọc JSON + schema + validation ────────────────────────────
      var t = System.currentTimeMillis()

      val rawDF = spark.read
        .schema(
          DataType.fromDDL(
            "_id STRING, _type STRING, _index STRING, _score DOUBLE, " +
            "_source STRUCT<Contract:STRING, Mac:STRING, TotalDuration:LONG, AppName:STRING>"
          ).asInstanceOf[StructType]
        )
        .option("mode", "PERMISSIVE")
        .json(paths: _*)
        .withColumn("source_file",        reverse(split(input_file_name(), "/")).getItem(0))
        .withColumn("run_id",             lit(runId))
        .withColumn("event_date",         to_date(substring(col("source_file"), 1, 8), "yyyyMMdd"))
        .withColumn("contract_id",        trim(upper(col("_source.Contract"))))
        .withColumn("mac_address",        upper(regexp_replace(col("_source.Mac"), "[:-]", "")))
        .withColumn("total_duration_sec", col("_source.TotalDuration").cast(LongType))
        .withColumn("app_name",           upper(col("_source.AppName")))
        .withColumn("elasticsearch_id",   col("_id"))
        .withColumn("loaded_at",          current_timestamp())
        // is_valid flag — O(n), không tạo Spark job thứ 2
        .withColumn("is_valid",
          col("contract_id").isNotNull                &&
          col("contract_id")        =!= "0"          &&
          col("mac_address").rlike("^[0-9A-F]{12}$") &&
          col("total_duration_sec").between(1, 86400)
        )
        // error_message để SilverTransform route quarantine
        .withColumn("error_message",
          when(col("contract_id").isNull || col("contract_id") === "0",
               "Contract is null or 0")
          .when(!col("mac_address").rlike("^[0-9A-F]{12}$"),
               "Invalid MAC format")
          .when(col("total_duration_sec") <= 0,
               "Negative or zero duration")
          .when(col("total_duration_sec") > 86400,
               "Duration exceeds 24h")
          .otherwise(null)
        )
        .select(
          "elasticsearch_id", "contract_id",    "mac_address",
          "total_duration_sec", "app_name",      "event_date",
          "source_file",        "run_id",         "loaded_at",
          "is_valid",           "error_message"
        )
        .persist(StorageLevel.MEMORY_AND_DISK)

      println(f"[1] Read + schema + validation | ${(System.currentTimeMillis()-t)/1000.0}%.1fs")

      // ── STEP 2: 1 Spark action duy nhất cho tất cả counts ────────────────
      t = System.currentTimeMillis()

      val counts = rawDF
        .agg(
          count(lit(1)).as("total"),
          sum(when(col("is_valid"), 1).otherwise(0)).as("valid_count")
        ).head()

      val inputCount    = counts.getAs[Long]("total")
      val validCount    = Option(counts.getAs[Long]("valid_count")).getOrElse(0L)
      val rejectedCount = inputCount - validCount

      println(
        f"[2] Counts (1 Spark action) | ${(System.currentTimeMillis()-t)/1000.0}%.1fs | " +
        s"total=$inputCount  valid=$validCount  rejected=$rejectedCount"
      )

      // ── STEP 3: Ghi Bronze lên S3 ─────────────────────────────────────────
      // Ghi TẤT CẢ rows — Bronze = raw as-is, Silver mới tách valid/rejected
      // Overwrite + partitionBy → idempotent: chạy lại cùng date không duplicate
      t = System.currentTimeMillis()

      rawDF
        .withColumn("year",  year(col("event_date")))
        .withColumn("month", month(col("event_date")))
        .withColumn("day",   dayofmonth(col("event_date")))
        .write
        .mode(SaveMode.Overwrite)
        .partitionBy("year", "month", "day")
        .parquet(bronzePath)

      rawDF.unpersist()
      println(f"[3] Bronze written → $bronzePath | ${(System.currentTimeMillis()-t)/1000.0}%.1fs")

      // ── STEP 4: Ghi _SUCCESS marker per date partition ────────────────────
      // Phải làm SAU khi Parquet đã write xong — không được đảo thứ tự
      writeSuccessMarkers(spark, processedDates)

      // ── STEP 5: Audit DONE ────────────────────────────────────────────────
      val finishedAt  = Timestamp.valueOf(LocalDateTime.now())
      val durationSec = ((System.currentTimeMillis() - t0) / 1000).toInt

      auditDone(runId, sourceFile, attempt,
                inputCount, validCount, rejectedCount,
                finishedAt, durationSec)

      println(
        s"\n[DONE] run_id=$runId | $elapsed | " +
        s"input=$inputCount  valid=$validCount  rejected=$rejectedCount"
      )

    } catch {
      case e: Exception =>
        val finishedAt = Timestamp.valueOf(LocalDateTime.now())
        auditFail(sourceFile, attempt, finishedAt,
                  Option(e.getMessage).getOrElse("Unknown error"))
        println(s"[ERROR] ${e.getMessage}")
        throw e
    } finally {
      spark.stop()
    }
  }
}