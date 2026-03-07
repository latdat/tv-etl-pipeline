import sys, os, time, boto3, psycopg2, calendar
from datetime import datetime

# ── Env Helpers ───────────────────────────────────────────────────────────────
get_env = lambda k, d=None: os.environ.get(k, d) or (sys.exit(f"[ERROR] Missing env: {k}") if d is None else d)

BUCKET     = get_env("S3_BUCKET", "latdat-tv-etl-bucket")
REGION     = get_env("AWS_REGION", "ap-southeast-1")
IAM_ROLE   = get_env("REDSHIFT_IAM_ROLE")
WORKGROUP  = get_env("ATHENA_WORKGROUP", "tv-etl-workgroup")
GLUE_DB    = get_env("GLUE_DATABASE", "tv_etl_db")

# ── CloudWatch Helper ─────────────────────────────────────────────────────────
def push_cw_metric(val: float, run_id: str):
    boto3.client("cloudwatch", region_name=REGION).put_metric_data(
        Namespace="TVETLPipeline",
        MetricData=[{"MetricName": "CopyVerifyFailed", "Value": val, "Unit": "Count", 
                     "Dimensions": [{"Name": "RunId", "Value": run_id}]}]
    )

# ── Athena & Redshift Helpers ─────────────────────────────────────────────────
def get_athena_count(client, table: str, cond: str = "") -> int:
    sql = f"SELECT COUNT(*) FROM {table}" + (f" WHERE {cond}" if cond else "")
    ex_id = client.start_query_execution(
        QueryString=sql, QueryExecutionContext={"Database": GLUE_DB},
        ResultConfiguration={"OutputLocation": f"s3://{BUCKET}/athena-results/"}, WorkGroup=WORKGROUP
    )["QueryExecutionId"]

    delay = 0.5
    while True:
        state = client.get_query_execution(QueryExecutionId=ex_id)["QueryExecution"]["Status"]["State"]
        if state == "SUCCEEDED": break
        if state in ("FAILED", "CANCELLED"): raise RuntimeError(f"Athena {ex_id} failed: {state}")
        time.sleep(delay)
        delay = min(delay * 2, 16)  # Exponential backoff max 16s

    res = client.get_query_results(QueryExecutionId=ex_id)
    return int(res["ResultSet"]["Rows"][1]["Data"][0]["VarCharValue"])

def get_redshift_conn():
    return psycopg2.connect(
        host=get_env("REDSHIFT_HOST"), 
        port=5439, 
        dbname=get_env("REDSHIFT_DB", "dev"),
        user=get_env("REDSHIFT_USER"), 
        password=get_env("REDSHIFT_PASSWORD"),
        sslmode="require"
    )

def exec_redshift(conn, sql: str, fetch=False):
    with conn.cursor() as cur:
        cur.execute(sql)
        if fetch:
            return cur.fetchone()[0]
        conn.commit()

# ── Main ──────────────────────────────────────────────────────────────────────
def run(date_str: str, run_id: str):
    print(f"\n[START] date={date_str} | run_id={run_id}")
    athena = boto3.client("athena", region_name=REGION)
    conn   = get_redshift_conn()

    d        = datetime.strptime(date_str, "%Y%m%d")
    last_day = calendar.monthrange(d.year, d.month)[1]  # 28/29/30/31 đúng tháng

    tasks = [
        {"name"      : "daily_summary",
         "athena_tbl": "daily_summary",
         "rs_tbl"    : "dm.daily_summary",
         "s3"        : f"s3://{BUCKET}/gold/daily_summary/year={d.year}/month={d.month}/",
         "cond"      : f"event_date BETWEEN DATE '{d.year}-{d.month:02d}-01' "
                       f"AND DATE '{d.year}-{d.month:02d}-{last_day:02d}'"},

        {"name"      : "rfm_segments",
         "athena_tbl": "rfm_segments",
         "rs_tbl"    : "dm.rfm_segments",
         "s3"        : f"s3://{BUCKET}/gold/rfm_segments/",
         "cond"      : ""}
    ]

    all_ok = True
    try:
        for t in tasks:
            print(f"\n[PROCESSING] {t['name']}")
            # TRUNCATE và COPY tách riêng — Redshift không hỗ trợ multi-statement
            exec_redshift(conn, f"TRUNCATE {t['rs_tbl']}")
            exec_redshift(conn, f"COPY {t['rs_tbl']} FROM '{t['s3']}' "
                                f"IAM_ROLE '{IAM_ROLE}' FORMAT AS PARQUET")

            athena_cnt = get_athena_count(athena, t['athena_tbl'], t['cond'])
            rs_cnt     = exec_redshift(conn,
                             f"SELECT COUNT(*) FROM {t['rs_tbl']}"
                             + (f" WHERE {t['cond']}" if t['cond'] else ""),
                             fetch=True)

            print(f"  -> Athena: {athena_cnt:,} | Redshift: {rs_cnt:,}")
            if athena_cnt != rs_cnt:
                print(f"  -> [MISMATCH] Lệch {abs(athena_cnt - rs_cnt):,} rows!")
                all_ok = False
    finally:
        conn.close()

    push_cw_metric(0 if all_ok else 1, run_id)
    if not all_ok:
        sys.exit(1)
    print("\n[DONE] All counts match.")

if __name__ == "__main__":
    if len(sys.argv) < 3:
        sys.exit("Usage: python quality/copy_to_redshift.py <date_yyyyMMdd> <run_id>")
    run(sys.argv[1], sys.argv[2])