"""
dq_checks.py — Bronze → Silver Data Quality checks
Usage: python quality/dq_checks.py <date_yyyyMMdd> <run_id>
"""
import sys, os, yaml, boto3
from datetime import datetime, date
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum as spark_sum, when, lit, max as spark_max

# ── CloudWatch helper ──────────────────────────────────────────────────────────
def push_cloudwatch_metric(metric_name: str, value: float, run_id: str) -> None:
    cw = boto3.client("cloudwatch", region_name=os.getenv("AWS_REGION", "ap-southeast-1"))
    cw.put_metric_data(
        Namespace  = "TVETLPipeline",
        MetricData = [{"MetricName": metric_name, "Value": value, "Unit": "Count",
                       "Dimensions": [{"Name": "RunId", "Value": run_id}]}]
    )
    print(f"[CW] {metric_name}={value}")

# ── [FIX 1] _SUCCESS marker check ─────────────────────────────────────────────
def check_success_marker(s3_bucket: str, year: int, month: int, day: int) -> bool:
    """Dùng boto3 thay vì Hadoop FileSystem — không bị lỗi config Spark."""
    s3 = boto3.client("s3", region_name=os.getenv("AWS_REGION", "ap-southeast-1"))
    key = f"bronze/logs/year={year}/month={month}/day={day}/_SUCCESS"
    try:
        s3.head_object(Bucket=s3_bucket, Key=key)
        print(f"[CHECK] _SUCCESS marker found: s3://{s3_bucket}/{key}")
        return True
    except Exception:
        print(f"[FAIL]  _SUCCESS marker NOT found: s3://{s3_bucket}/{key}")
        return False

# ── DQ assert ─────────────────────────────────────────────────────────────────
def assert_dq_passed(failed: list, run_id: str) -> None:
    push_cloudwatch_metric("DQChecksFailed", len(failed), run_id)
    if failed:
        print(f"[DQ FAILED] {len(failed)} check(s):")
        for f in failed: print(f"  ✗ {f}")
        sys.exit(1)
    print("[DQ PASSED] All checks passed")

# ── Main ───────────────────────────────────────────────────────────────────────
def run(date_str: str, run_id: str) -> None:
    with open("quality/dq_rules.yml") as f:
        rules = yaml.safe_load(f)["bronze_to_silver"]

    bucket = os.getenv("S3_BUCKET", "latdat-tv-etl-bucket")
    region = os.getenv("AWS_REGION", "ap-southeast-1")
    d      = datetime.strptime(date_str, "%Y%m%d")
    year, month, day = d.year, d.month, d.day          # ← thêm dòng này
    path   = f"s3a://{bucket}/bronze/logs/year={year}/month={month}/day={day}"

    spark = SparkSession.builder \
            .appName(f"TiviDQ_{date_str}") \
            .master("local[*]") \
            .config("spark.driver.memory", "8g") \
            .config("spark.jars.packages",
                    "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262") \
            .config("spark.hadoop.fs.s3a.access.key",
                    os.getenv("AWS_ACCESS_KEY_ID")) \
            .config("spark.hadoop.fs.s3a.secret.key",
                    os.getenv("AWS_SECRET_ACCESS_KEY")) \
            .config("spark.hadoop.fs.s3a.endpoint",
                    f"s3.{os.getenv('AWS_REGION','ap-southeast-1')}.amazonaws.com") \
            .config("spark.hadoop.fs.s3a.impl",
                    "org.apache.hadoop.fs.s3a.S3AFileSystem") \
            .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                    "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider") \
            .config("spark.hadoop.fs.s3a.connection.timeout",          "300000") \
            .config("spark.hadoop.fs.s3a.socket.timeout",              "300000") \
            .config("spark.hadoop.fs.s3a.connection.establish.timeout","5000")   \
            .config("spark.hadoop.fs.s3a.threads.keepalivetime",       "60")     \
            .config("spark.hadoop.fs.s3a.multipart.purge.age",         "86400")  \
            .config("spark.hadoop.fs.s3a.retry.limit",                 "3")      \
            .config("spark.sql.adaptive.enabled", "true") \
            .getOrCreate()

    # [FIX 1] Check _SUCCESS trước khi đọc
    
    if not check_success_marker(bucket, year, month, day):
        push_cloudwatch_metric("DQChecksFailed", 1, run_id)
        print("[FAIL] Bronze _SUCCESS marker missing")
        sys.exit(1)

    df = spark.read.parquet(path)

    # 1 Spark action duy nhất — tất cả agg trong 1 lần collect()
    stats = df.agg(
        count(lit(1)).alias("total"),
        spark_sum(when(~col("is_valid"), 1).otherwise(0)).alias("rejected"),
        spark_sum(when(col("elasticsearch_id").isNull(), 1).otherwise(0)).alias("null_es_id"),
        spark_sum(when(col("contract_id").isNull(), 1).otherwise(0)).alias("null_contract"),
        spark_sum(when(col("total_duration_sec").isNull(), 1).otherwise(0)).alias("null_duration"),
        # [FIX 4] range_check từ rules.yml
        spark_sum(when(
            (col("total_duration_sec") < 1) | (col("total_duration_sec") > 86400), 1
        ).otherwise(0)).alias("range_violation"),
        spark_max(col("event_date")).alias("max_date"),
    ).collect()[0]

    total    = stats["total"]    or 0
    rejected = stats["rejected"] or 0
    rej_rate = rejected / total  if total > 0 else 0

    print(f"\n[DQ STATS] date={date_str}")
    print(f"  total={total:,}  rejected={rejected:,}  rejection_rate={rej_rate:.2%}")
    print(f"  null_es_id={stats['null_es_id']}  null_contract={stats['null_contract']}  null_duration={stats['null_duration']}")
    print(f"  range_violation={stats['range_violation']}  max_event_date={stats['max_date']}")

    # ── Evaluate rules ─────────────────────────────────────────────────────────
    failed = []

    # Null checks
    if stats["null_es_id"]   > 0:
        failed.append(f"null elasticsearch_id={stats['null_es_id']} (threshold=0)")
    if stats["null_contract"] > 0:
        failed.append(f"null contract_id={stats['null_contract']} (threshold=0)")

    # [FIX 3] null_duration map vào failed
    null_dur_threshold = rules["null_checks"][2]["threshold"]  # 0.001
    if total > 0 and stats["null_duration"] / total > null_dur_threshold:
        failed.append(
            f"null total_duration_sec rate={stats['null_duration']/total:.3%} "
            f"> threshold={null_dur_threshold}"
        )

    # [FIX 4] Range check
# Range check — chỉ fail nếu > 0.1% rows vi phạm
    if stats["range_violation"] > 0:
        oor_rate = stats["range_violation"] / total
    range_threshold = rules["range_checks"][0].get("max_violation_rate", 0.002)
    if stats["range_violation"] > 0:
        oor_rate = stats["range_violation"] / total
        if oor_rate > range_threshold:
            failed.append(
                f"range violation total_duration_sec: {stats['range_violation']} rows "
                f"({oor_rate:.2%}) out of [1, 86400]"
            )
        else:
            print(f"  [WARN] Range violation: {stats['range_violation']} rows "
                f"({oor_rate:.4%}) — within tolerance {range_threshold:.1%}")
    # Volume check
    min_rows = rules["volume_check"]["min_rows_per_day"]
    if total < min_rows:
        failed.append(f"total_rows {total:,} < min {min_rows:,}")

    # Rejection rate check
    max_rej = rules["volume_check"]["max_rejection_rate"]
    if rej_rate > max_rej:
        failed.append(f"rejection_rate {rej_rate:.2%} > max {max_rej:.0%}")

    # [FIX 2] Freshness check — dùng rules thay vì hardcode
    if stats["max_date"]:
            delay_hours = (date.today() - stats["max_date"]).total_seconds() / 3600
            max_delay   = rules["freshness_check"]["max_delay_hours"]
            is_backfill = delay_hours > 24 * 30  # data cũ hơn 30 ngày = backfill
            if not is_backfill and delay_hours > max_delay:
                failed.append(
                    f"freshness: max_event_date={stats['max_date']} "
                    f"delay={delay_hours:.1f}h > max={max_delay}h"
                )
            elif is_backfill:
                print(f"  [SKIP] Freshness check skipped — backfill mode (delay={delay_hours/24:.0f} days)")

    spark.stop()
    assert_dq_passed(failed, run_id)

if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: python quality/dq_checks.py <date_yyyyMMdd> <run_id>")
        sys.exit(1)
    run(sys.argv[1], sys.argv[2])