# TV ETL Pipeline

![Spark](https://img.shields.io/badge/Spark-3.5.0-orange)
![AWS](https://img.shields.io/badge/AWS-S3%20%7C%20Glue%20%7C%20Athena%20%7C%20Redshift-yellow)
![dbt](https://img.shields.io/badge/dbt-1.10-green)
![Airflow](https://img.shields.io/badge/Airflow-2.9.1-blue)

End-to-end data engineering pipeline xử lý TV viewing logs từ raw JSON → Redshift data mart, được xây dựng trên AWS với kiến trúc Medallion (Bronze → Silver → Gold).

---

## Kiến trúc tổng quan

```
Raw JSON (Local)
     │
     ▼
┌─────────────┐
│  BRONZE     │  TiviLogETL.scala — Spark
│  S3 Parquet │  Validate is_valid flag, ghi _SUCCESS marker
└──────┬──────┘
       │
       ▼
┌─────────────┐
│  DQ CHECK   │  dq_checks.py — PySpark
│  Validation │  Null checks, range checks, freshness, CloudWatch
└──────┬──────┘
       │
       ▼
┌─────────────┐
│  SILVER     │  SilverTransform.scala — Spark
│  S3 Parquet │  Valid rows → Silver, Invalid rows → Quarantine
└──────┬──────┘
       │
       ▼
┌─────────────┐
│  GOLD       │  GoldAggregate.scala — Spark
│  S3 Parquet │  daily_summary (groupBy date+app)
│             │  rfm_segments (RFM per contract)
└──────┬──────┘
       │
       ▼
┌─────────────┐
│  GLUE/ATHENA│  Glue Crawlers → Glue Catalog
│  Catalog    │  Athena ad-hoc queries
└──────┬──────┘
       │
       ▼
┌─────────────┐
│  REDSHIFT   │  copy_to_redshift.py
│  Serverless │  COPY từ S3 Gold → dm.daily_summary, dm.rfm_segments
└──────┬──────┘
       │
       ▼
┌─────────────┐
│  dbt        │  Staging views + Mart tables
│  Transforms │  mart_app_performance, mart_customer_360
└──────┬──────┘
       │
       ▼
┌─────────────┐
│  AIRFLOW    │  Docker — DAG orchestration
│  Scheduler  │  tv_etl_daily (schedule) + tv_etl_backfill (manual)
└─────────────┘
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| Ingestion & Transform | Apache Spark 3.5.0 (Scala 2.12) |
| Storage | AWS S3 (Parquet, Snappy) |
| Catalog | AWS Glue Data Catalog |
| Query | Amazon Athena |
| Data Warehouse | Amazon Redshift Serverless |
| Data Quality | PySpark + boto3 + CloudWatch |
| Data Modeling | dbt-redshift 1.10 |
| Orchestration | Apache Airflow 2.9.1 (Docker) |
| Region | ap-southeast-1 (Singapore) |

---

## Cấu trúc thư mục

```
tv-etl-pipeline/
├── etl/
│   ├── src/main/scala/tvlog/
│   │   ├── TiviLogETL.scala        # Bronze ETL
│   │   ├── SilverTransform.scala   # Silver Transform
│   │   └── GoldAggregate.scala     # Gold Aggregate
│   └── build.sbt
├── quality/
│   ├── dq_checks.py                # Data Quality checks
│   ├── dq_rules.yml                # DQ rules config
│   └── copy_to_redshift.py         # COPY Gold → Redshift
├── dbt/
│   ├── dbt_project.yml
│   ├── packages.yml
│   └── models/
│       ├── staging/
│       │   ├── stg_fact_logs.sql
│       │   ├── stg_daily_summary.sql
│       │   ├── stg_rfm_segments.sql
│       │   └── schema.yml
│       └── marts/
│           ├── mart_app_performance.sql
│           └── mart_customer_360.sql
├── airflow/
│   ├── docker-compose.yml
│   └── dags/
│       ├── tv_etl_daily.py         # Daily schedule DAG
│       └── tv_etl_backfill.py      # Manual backfill DAG
├── sql/
│   └── ddl/
│       └── 01_redshift_schema.sql
└── .env.example                    # Credentials template (không commit .env)
```

---

## S3 Layout

```
s3://latdat-tv-etl-bucket/
├── bronze/logs/
│   └── year=YYYY/month=M/day=D/
│       ├── part-*.parquet
│       └── _SUCCESS
├── silver/fact_logs/
│   └── year=YYYY/month=M/day=D/
│       ├── part-*.parquet
│       └── _SUCCESS
├── gold/
│   ├── daily_summary/year=YYYY/month=M/
│   └── rfm_segments/
├── quarantine/
│   └── event_date=YYYY-MM-DD/
└── athena-results/
```

---

## Environment Variables (.env)

```env
AWS_ACCESS_KEY_ID=
AWS_SECRET_ACCESS_KEY=
AWS_REGION=ap-southeast-1
S3_BUCKET=latdat-tv-etl-bucket

REDSHIFT_HOST=<workgroup>.ap-southeast-1.redshift-serverless.amazonaws.com
REDSHIFT_DB=dev
REDSHIFT_USER=admin
REDSHIFT_PASSWORD=
REDSHIFT_IAM_ROLE=arn:aws:iam::<account>:role/tv-etl-redshift-role

ATHENA_WORKGROUP=tv-etl-workgroup
GLUE_DATABASE=tv_etl_db
SILVER_CRAWLER_NAME=tv-etl-silver-crawler
GOLD_CRAWLER_NAME=tv-etl-gold-crawler
```

---

## Setup & Chạy

### Yêu cầu

- Java 17 (Eclipse Temurin)
- Scala / sbt
- Python 3.12 + pip
- Docker Desktop
- AWS CLI (đã configure)

### Load environment (mỗi terminal mới)

```powershell
. .\load-env.ps1
```

### Phase 1 — Bronze ETL

```powershell
cd etl
$env:SBT_OPTS = "-Xmx20g -Xms8g -XX:+UseG1GC"
sbt "runMain tvlog.TiviLogETL logs/dataset/log_content 20220401 20220430 BRONZE"
```

Output: `s3://latdat-tv-etl-bucket/bronze/logs/year=2022/month=4/day=*/`

### Phase 2 — Data Quality

```powershell
python quality/dq_checks.py 20220401 <run_id>
```

Rules cấu hình trong `quality/dq_rules.yml`:
- Null check: `es_id`, `contract_id`, `total_duration_sec`
- Range check: `total_duration_sec` trong [1, 86400], tolerance 0.2%
- Freshness check: bỏ qua nếu backfill mode (delay > 7 ngày)

### Phase 3 — Silver Transform

```powershell
cd etl
sbt "runMain tvlog.SilverTransform 20220401 20220430 <run_id>"
```

- Valid rows → `s3://.../silver/fact_logs/`
- Invalid rows → `s3://.../quarantine/`

### Phase 4 — Gold Aggregate

```powershell
cd etl
$env:SBT_OPTS = "-Xmx20g -Xms8g -XX:+UseG1GC"
sbt "runMain tvlog.GoldAggregate <run_id>"
```

Output:
- `s3://.../gold/daily_summary/` — aggregated by date + app
- `s3://.../gold/rfm_segments/` — RFM per contract

### Phase 5 — Glue Crawlers

```powershell
aws glue start-crawler --name tv-etl-silver-crawler --region ap-southeast-1
aws glue start-crawler --name tv-etl-gold-crawler --region ap-southeast-1
aws glue get-crawler --name tv-etl-gold-crawler --query "Crawler.State" --region ap-southeast-1
```

### Phase 6 — Copy to Redshift

```powershell
python quality/copy_to_redshift.py 20220430 <run_id>
```

Verify: Athena count = Redshift count cho cả `daily_summary` và `rfm_segments`. CloudWatch metric `CopyVerifyFailed=0` nếu khớp.

### Phase 7 — dbt

```powershell
cd dbt
dbt deps
dbt run
dbt test
```

Models:

| Model | Type | Mô tả |
|---|---|---|
| `stg_fact_logs` | view | Cleaned Silver fact_logs |
| `stg_daily_summary` | view | Cleaned Gold daily_summary |
| `stg_rfm_segments` | view | Cleaned RFM + segment_label |
| `mart_app_performance` | table | Daily app metrics + % share |
| `mart_customer_360` | table | Per-contract view join RFM |

### Phase 8 — Airflow

```powershell
cd airflow
docker compose up airflow-init       # Chạy 1 lần duy nhất
docker compose up -d
```

UI: http://localhost:8080 — login `admin` / `admin`

**DAGs:**
- `tv_etl_daily` — chạy lúc 01:00 UTC+7 hằng ngày, tự động
- `tv_etl_backfill` — trigger thủ công với `from_date`, `to_date`

**DAG flow:**
```
bronze_etl → dq_check → silver_transform → [crawl_silver, crawl_gold] → copy_to_redshift → dbt_run
```

---

## Redshift Schema

```
dev/
├── dm/
│   ├── fact_logs          DISTKEY(contract_id) SORTKEY(event_date)
│   ├── daily_summary      DISTSTYLE EVEN SORTKEY(event_date, app_name)
│   └── rfm_segments       DISTKEY(contract_id) SORTKEY(segment)
└── audit/
    └── pipeline_runs      DISTSTYLE ALL SORTKEY(started_at)
```

---

## Data Quality Rules

| Check | Column | Threshold | Action |
|---|---|---|---|
| Not null | `es_id`, `contract_id`, `total_duration_sec` | 0 | FAIL |
| Range | `total_duration_sec` ∈ [1, 86400] | > 0.2% → FAIL | WARN / FAIL |
| Freshness | `event_date` | delay > 7 ngày → skip | SKIP (backfill) |
| _SUCCESS | partition marker | missing → skip | SKIP partition |

---

## Monitoring

- **CloudWatch namespace:** `TVETLPipeline`
- **Metrics:** `DQChecksFailed`, `PipelineFailure`, `CopyVerifyFailed`
- **SNS:** Email alert khi alarm trigger
- **Audit table:** `audit.pipeline_runs` — mỗi layer ghi 1 record với `run_id`, `input_count`, `output_count`, `rejected_count`, `duration_sec`

---

## Kết quả thực tế (tháng 4/2022 — 30 ngày)

| Layer | Rows | Ghi chú |
|---|---|---|
| Bronze | 49,364,615 | Raw logs, 30 partitions |
| Silver | 47,733,173 | Valid rows (~98.7% pass rate) |
| Quarantine | 1,631,442 | Invalid rows (contract null, MAC sai, duration out of range) |
| daily_summary | 212 | 30 ngày × ~7 apps |
| rfm_segments | 1,920,510 | Unique contracts |

---

## Tắt AWS khi không dùng

```
Redshift Serverless tự pause sau idle — không cần làm gì
S3, Glue, Athena, CloudWatch không tốn tiền khi idle

Khi xong project hoàn toàn:
Console → S3 → xóa objects → xóa bucket
Console → Redshift → Delete workgroup → Delete namespace
Console → IAM → xóa user tv-etl-spark + roles
```
