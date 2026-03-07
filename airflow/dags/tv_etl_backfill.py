"""
tv_etl_backfill.py — Manual backfill DAG cho late-arriving data
Trigger thủ công với params: from_date, to_date (yyyyMMdd)

Usage:
  docker exec -it airflow-webserver airflow dags trigger tv_etl_backfill `
    --conf "{\"from_date\": \"20220401\", \"to_date\": \"20220430\"}"
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

# ── Default args ───────────────────────────────────────────────────────────────
default_args = {
    "owner"           : "tv-etl",
    "retries"         : 1,
    "retry_delay"     : timedelta(minutes=5),
    "email_on_failure": False,
}

# ── DAG ────────────────────────────────────────────────────────────────────────
with DAG(
    dag_id          = "tv_etl_backfill",
    default_args    = default_args,
    description     = "Manual backfill: Bronze → DQ → Silver → Crawlers → Redshift → dbt",
    schedule        = None,    # Manual trigger only — không schedule tự động
    start_date      = datetime(2022, 1, 1),
    catchup         = False,
    max_active_runs = 1,       # Chỉ 1 backfill chạy 1 lúc — tránh race condition S3
    tags            = ["tv-etl", "backfill"],
    params          = {
        "from_date": "20220401",   # Default — override khi trigger
        "to_date"  : "20220430",
    }
) as dag:

    # ── Task 1: Bronze ETL (date range) ───────────────────────────────────────
    bronze = BashOperator(
        task_id = "bronze_etl",
        bash_command = (
            "cd /opt/airflow/dags/../../../etl && "
            "sbt \"runMain tvlog.TiviLogETL "
            "logs/dataset/log_content "
            "{{ params.from_date }} {{ params.to_date }} "
            "BRONZE\""
        ),
    )

    # ── Task 2: DQ Check — chạy cho từng ngày trong range ────────────────────
    # Dùng bash loop vì DQ check per-date
    dq_check = BashOperator(
        task_id = "dq_check",
        bash_command = """
            FROM={{ params.from_date }}
            TO={{ params.to_date }}
            d=$FROM
            while [ "$d" -le "$TO" ]; do
                echo "[DQ] Checking $d"
                python /opt/airflow/dags/../../../quality/dq_checks.py $d {{ run_id }}
                d=$(date -d "$d + 1 day" +%Y%m%d 2>/dev/null || \
                    python3 -c "
from datetime import datetime, timedelta
d = datetime.strptime('$d', '%Y%m%d') + timedelta(days=1)
print(d.strftime('%Y%m%d'))")
            done
        """,
    )

    # ── Task 3: Silver Transform (date range) ─────────────────────────────────
    silver = BashOperator(
        task_id = "silver_transform",
        bash_command = (
            "cd /opt/airflow/dags/../../../etl && "
            "sbt \"runMain tvlog.SilverTransform "
            "{{ params.from_date }} {{ params.to_date }} "
            "{{ run_id }}\""
        ),
    )

    # ── Task 4: Crawlers ──────────────────────────────────────────────────────
    crawl_silver = BashOperator(
        task_id = "crawl_silver",
        bash_command = (
            "aws glue start-crawler "
            "--name $SILVER_CRAWLER_NAME "
            "--region $AWS_REGION && "
            "aws glue wait crawler-ready "
            "--name $SILVER_CRAWLER_NAME"
        ),
    )

    crawl_gold = BashOperator(
        task_id = "crawl_gold",
        bash_command = (
            "aws glue start-crawler "
            "--name $GOLD_CRAWLER_NAME "
            "--region $AWS_REGION && "
            "aws glue wait crawler-ready "
            "--name $GOLD_CRAWLER_NAME"
        ),
    )

    # ── Task 5: Copy to Redshift ──────────────────────────────────────────────
    # Backfill dùng to_date làm date param — COPY tháng của to_date
    copy_redshift = BashOperator(
        task_id = "copy_to_redshift",
        bash_command = (
            "python /opt/airflow/dags/../../../quality/copy_to_redshift.py "
            "{{ params.to_date }} "
            "{{ run_id }}"
        ),
    )

    # ── Task 6: dbt ───────────────────────────────────────────────────────────
    dbt_run = BashOperator(
        task_id = "dbt_run",
        bash_command = (
            "cd /opt/airflow/dags/../../../dbt && "
            "dbt run --profiles-dir . && "
            "dbt test --profiles-dir ."
        ),
    )

    # ── Dependencies ──────────────────────────────────────────────────────────
    bronze >> dq_check >> silver >> [crawl_silver, crawl_gold] >> copy_redshift >> dbt_run