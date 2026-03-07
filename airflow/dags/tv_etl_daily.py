"""
tv_etl_daily.py — Daily pipeline DAG
Schedule: 01:00 UTC+7 mỗi ngày (18:00 UTC hôm trước)
Flow: bronze → dq_check → silver → crawlers → copy_redshift → dbt
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

# ── Default args ───────────────────────────────────────────────────────────────
default_args = {
    "owner"           : "tv-etl",
    "retries"         : 1,
    "retry_delay"     : timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry"  : False,
}

# ── DAG ────────────────────────────────────────────────────────────────────────
with DAG(
    dag_id          = "tv_etl_daily",
    default_args    = default_args,
    description     = "Daily TV ETL: Bronze → DQ → Silver → Crawlers → Redshift → dbt",
    schedule        = "0 18 * * *",   # 18:00 UTC = 01:00 UTC+7
    start_date      = datetime(2022, 4, 1),
    catchup         = False,
    max_active_runs = 1,
    tags            = ["tv-etl", "daily"],
) as dag:

    # ── Task 1: Bronze ETL ─────────────────────────────────────────────────────
    # Chạy TiviLogETL.scala: đọc JSON → ghi S3 Bronze + _SUCCESS marker
    bronze = BashOperator(
        task_id = "bronze_etl",
        bash_command = (
            "cd /opt/airflow/dags/../../../etl && "
            "sbt \"runMain tvlog.TiviLogETL "
            "logs/dataset/log_content "
            "{{ ds_nodash }} {{ ds_nodash }} "   # ds_nodash = yyyyMMdd
            "BRONZE\""
        ),
        env = {
            **os.environ,
            "RUN_DATE": "{{ ds_nodash }}",
        }
    )

    # ── Task 2: DQ Check ──────────────────────────────────────────────────────
    # Validate Bronze partition trước khi đưa lên Silver
    dq_check = BashOperator(
        task_id = "dq_check",
        bash_command = (
            "python /opt/airflow/dags/../../../quality/dq_checks.py "
            "{{ ds_nodash }} "
            "{{ run_id }}"
        ),
    )

    # ── Task 3: Silver Transform ──────────────────────────────────────────────
    # SilverTransform.scala: Bronze → Silver (valid) + Quarantine (invalid)
    silver = BashOperator(
        task_id = "silver_transform",
        bash_command = (
            "cd /opt/airflow/dags/../../../etl && "
            "sbt \"runMain tvlog.SilverTransform "
            "{{ ds_nodash }} {{ ds_nodash }} "
            "{{ run_id }}\""
        ),
    )

    # ── Task 4: Trigger Glue Crawlers ─────────────────────────────────────────
    # Crawl Silver + Gold để cập nhật Glue Catalog cho Athena
    crawl_silver = BashOperator(
        task_id = "crawl_silver",
        bash_command = (
            "aws glue start-crawler "
            "--name $SILVER_CRAWLER_NAME "
            "--region $AWS_REGION && "
            # Chờ crawler xong trước khi tiếp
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
    # COPY Gold data từ S3 → Redshift + verify counts
    copy_redshift = BashOperator(
        task_id = "copy_to_redshift",
        bash_command = (
            "python /opt/airflow/dags/../../../quality/copy_to_redshift.py "
            "{{ ds_nodash }} "
            "{{ run_id }}"
        ),
    )

    # ── Task 6: dbt run + test ────────────────────────────────────────────────
    dbt_run = BashOperator(
        task_id = "dbt_run",
        bash_command = (
            "cd /opt/airflow/dags/../../../dbt && "
            "dbt run --profiles-dir . && "
            "dbt test --profiles-dir ."
        ),
    )

    # ── Dependencies ──────────────────────────────────────────────────────────
    # bronze → dq_check → silver → [crawl_silver, crawl_gold] → copy_redshift → dbt_run
    bronze >> dq_check >> silver >> [crawl_silver, crawl_gold] >> copy_redshift >> dbt_run