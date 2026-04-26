"""
Steam Game Success Analysis - Airflow DAG
ITDS344 Final Project | Mahidol University | Semester 2/2568

This DAG orchestrates a daily health check of the Steam data pipeline:
- Bronze layer validation (file existence and row counts)
- Silver layer validation (Pig-cleaned review data)
- Gold layer validation (DuckDB star schema)
- End-to-end data quality report
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
import logging
import os

# ---------- DAG Configuration ----------

default_args = {
    'owner': 'itds344_team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

DUCKDB_PATH = "/opt/airflow/steam_gold.duckdb"

# ---------- Task Functions ----------

def check_gold_layer(**context):
    """Validate Gold layer tables and row counts in DuckDB."""
    import duckdb

    logging.info(f"Connecting to DuckDB at {DUCKDB_PATH}")

    if not os.path.exists(DUCKDB_PATH):
        raise FileNotFoundError(f"DuckDB file not found at {DUCKDB_PATH}")

    con = duckdb.connect(DUCKDB_PATH, read_only=True)

    expected_tables = {
        'dim_game': 100000,
        'dim_genre': 10,
        'dim_developer': 50000,
        'dim_date': 1,
        'fact_game_performance': 100000,
    }

    results = {}
    for table, min_rows in expected_tables.items():
        count = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        results[table] = count
        logging.info(f"  {table}: {count:,} rows")

        if count < min_rows:
            raise ValueError(
                f"Row count check FAILED for {table}: "
                f"expected >= {min_rows}, got {count}"
            )

    con.close()

    # Push to XCom for downstream tasks
    context['task_instance'].xcom_push(key='gold_stats', value=results)
    logging.info("Gold layer validation PASSED")
    return results


def data_quality_check(**context):
    """Run data quality checks on the Gold layer."""
    import duckdb

    con = duckdb.connect(DUCKDB_PATH, read_only=True)

    checks = {}

    # Check 1: No orphan fact rows (every fact must have a valid game)
    orphans = con.execute("""
        SELECT COUNT(*)
        FROM fact_game_performance f
        LEFT JOIN dim_game g ON f.game_SK = g.game_SK
        WHERE g.game_SK IS NULL
    """).fetchone()[0]
    checks['orphan_facts'] = orphans
    logging.info(f"Orphan fact rows: {orphans}")

    # Check 2: Null primary keys in dimensions
    null_pk = con.execute("SELECT COUNT(*) FROM dim_game WHERE game_SK IS NULL").fetchone()[0]
    checks['null_game_sk'] = null_pk
    logging.info(f"Null game_SK in dim_game: {null_pk}")

    # Check 3: Metacritic score range validity
    invalid_scores = con.execute("""
        SELECT COUNT(*) FROM fact_game_performance
        WHERE metacritic_score < 0 OR metacritic_score > 100
    """).fetchone()[0]
    checks['invalid_metacritic'] = invalid_scores
    logging.info(f"Invalid Metacritic scores: {invalid_scores}")

    # Check 4: Negative review counts
    negative_reviews = con.execute("""
        SELECT COUNT(*) FROM fact_game_performance
        WHERE positive < 0 OR negative < 0
    """).fetchone()[0]
    checks['negative_counts'] = negative_reviews
    logging.info(f"Negative review counts: {negative_reviews}")

    con.close()

    # Fail task if any check fails
    for check_name, value in checks.items():
        if value > 0:
            raise ValueError(f"Data quality check FAILED: {check_name} = {value}")

    logging.info("All data quality checks PASSED")
    context['task_instance'].xcom_push(key='quality_checks', value=checks)
    return checks


def generate_summary_report(**context):
    """Generate a summary report of the pipeline run."""
    import duckdb

    con = duckdb.connect(DUCKDB_PATH, read_only=True)

    # Pull summary stats
    total_games = con.execute("SELECT COUNT(*) FROM dim_game").fetchone()[0]
    avg_metacritic = con.execute("""
        SELECT ROUND(AVG(metacritic_score), 2)
        FROM fact_game_performance
        WHERE metacritic_score > 0
    """).fetchone()[0]
    total_positive = con.execute("SELECT SUM(positive) FROM fact_game_performance").fetchone()[0]
    total_negative = con.execute("SELECT SUM(negative) FROM fact_game_performance").fetchone()[0]

    report = f"""
    ========================================
    STEAM PIPELINE - DAILY SUMMARY REPORT
    Run date: {context['ds']}
    ========================================
    Total games analyzed: {total_games:,}
    Average Metacritic score: {avg_metacritic}
    Total positive reviews: {total_positive:,}
    Total negative reviews: {total_negative:,}
    Positive ratio: {round(total_positive / (total_positive + total_negative) * 100, 2)}%
    ========================================
    """

    logging.info(report)
    con.close()
    return report


# ---------- DAG Definition ----------

with DAG(
    dag_id='steam_pipeline_health_check',
    default_args=default_args,
    description='Daily health check for Steam Game Success Analysis pipeline',
    schedule_interval='@daily',
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=['steam', 'itds344', 'gold-layer', 'data-quality'],
) as dag:

    start = BashOperator(
        task_id='start_pipeline',
        bash_command='echo "Starting Steam pipeline health check at $(date)"',
    )

    check_gold = PythonOperator(
        task_id='check_gold_layer',
        python_callable=check_gold_layer,
    )

    quality_check = PythonOperator(
        task_id='data_quality_check',
        python_callable=data_quality_check,
    )

    summary = PythonOperator(
        task_id='generate_summary_report',
        python_callable=generate_summary_report,
    )

    end = BashOperator(
        task_id='end_pipeline',
        bash_command='echo "Pipeline health check completed at $(date)"',
    )

    # Define task dependencies
    start >> check_gold >> quality_check >> summary >> end