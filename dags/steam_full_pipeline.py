"""
Steam Full Pipeline DAG - Orchestrates Incremental Ingestion + Validation
ITDS344 Final Project | Mahidol University | Semester 2/2568

This DAG demonstrates full end-to-end orchestration:
1. Incremental ingestion from Steam API into MongoDB (with idempotency)
2. Gold layer validation
3. Data quality checks
4. Summary report generation

Key features proven by this DAG:
- Incremental loading: watermark-based, fetches only new news items
- Idempotency: upsert by unique gid, re-runs don't duplicate data
- Error handling: retry logic, per-task error isolation
- Logging: structured logs at each step
"""

from datetime import datetime, timedelta, timezone
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
import logging
import os

default_args = {
    'owner': 'itds344_team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=2),
}

DUCKDB_PATH = "/opt/airflow/steam_gold.duckdb"
# When running inside Docker, use host.docker.internal to reach MongoDB on host
MONGO_URI = "mongodb://host.docker.internal:27017/"
MONGO_DB = "steam_project"
COLLECTION_NEWS = "bronze_steam_news"
COLLECTION_WATERMARK = "ingestion_watermark"
MAX_GAMES = 100  # Smaller batch for faster DAG runs

# ---------- Task Functions ----------

def incremental_steam_ingestion(**context):
    """
    Incremental ingestion of Steam API news into MongoDB.
    - Uses watermark-based incremental loading
    - Guarantees idempotency via upsert by gid
    """
    import requests
    import time
    import pandas as pd
    from pymongo import MongoClient, UpdateOne, ASCENDING

    logging.info("=" * 60)
    logging.info("INCREMENTAL INGESTION STARTED")
    logging.info("=" * 60)

    # Connect MongoDB
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000)
    client.admin.command("ping")
    db = client[MONGO_DB]

    # Ensure indexes (idempotent)
    db[COLLECTION_NEWS].create_index([("gid", ASCENDING)], unique=True)
    db[COLLECTION_WATERMARK].create_index([("appid", ASCENDING)], unique=True)

    # Load app IDs - use a hardcoded small list for demo reliability
    # In production this would read from parquet/HDFS
    demo_app_ids = [
        "730",      # CS2
        "570",      # Dota 2
        "578080",   # PUBG
        "440",      # TF2
        "252490",   # Rust
        "1172470",  # Apex Legends
        "271590",   # GTA V
        "413150",   # Stardew Valley
        "292030",   # Witcher 3
        "1086940",  # Baldur's Gate 3
    ]
    logging.info(f"Processing {len(demo_app_ids)} demo app IDs")

    stats = {
        "games_processed": 0,
        "games_with_new_items": 0,
        "games_skipped_no_new": 0,
        "games_failed": 0,
        "total_new_items": 0,
        "total_items_upserted": 0,
    }

    for appid in demo_app_ids:
        try:
            # Get watermark
            wm_doc = db[COLLECTION_WATERMARK].find_one({"appid": appid})
            watermark = wm_doc.get("last_news_date", 0) if wm_doc else 0

            # Fetch from API
            url = f"http://api.steampowered.com/ISteamNews/GetNewsForApp/v0002/?appid={appid}&count=5&format=json"
            response = requests.get(url, timeout=10)
            response.raise_for_status()
            news_items = response.json().get("appnews", {}).get("newsitems", [])

            # Filter to only new items
            new_items = [item for item in news_items if item.get("date", 0) > watermark]

            if not new_items:
                stats["games_skipped_no_new"] += 1
                stats["games_processed"] += 1
                continue

            # Upsert (idempotent by gid)
            ingested_at = datetime.now(timezone.utc).isoformat()
            operations = [
                UpdateOne(
                    {"gid": item["gid"]},
                    {"$set": {
                        "gid": item["gid"],
                        "appid": appid,
                        "title": item.get("title"),
                        "url": item.get("url"),
                        "date": item.get("date"),
                        "ingested_at": ingested_at,
                        "source": "steam_web_api",
                    }},
                    upsert=True,
                )
                for item in new_items
            ]
            result = db[COLLECTION_NEWS].bulk_write(operations, ordered=False)

            # Update watermark
            latest_date = max(item["date"] for item in new_items)
            db[COLLECTION_WATERMARK].update_one(
                {"appid": appid},
                {
                    "$set": {
                        "appid": appid,
                        "last_news_date": latest_date,
                        "last_run_at": datetime.now(timezone.utc).isoformat(),
                    },
                    "$inc": {
                        "total_items_ingested": len(new_items),
                        "total_runs": 1,
                    },
                },
                upsert=True,
            )

            stats["games_with_new_items"] += 1
            stats["games_processed"] += 1
            stats["total_new_items"] += len(new_items)
            stats["total_items_upserted"] += result.upserted_count + result.modified_count
            time.sleep(0.3)

        except Exception as e:
            logging.warning(f"Failed for appid={appid}: {e}")
            stats["games_failed"] += 1

    total_docs = db[COLLECTION_NEWS].count_documents({})

    logging.info("=" * 60)
    logging.info("INCREMENTAL INGESTION COMPLETE")
    logging.info(f"  Games processed:       {stats['games_processed']}")
    logging.info(f"  Games with new items:  {stats['games_with_new_items']}")
    logging.info(f"  Games skipped (no new):{stats['games_skipped_no_new']}")
    logging.info(f"  Games failed:          {stats['games_failed']}")
    logging.info(f"  New items this run:    {stats['total_new_items']}")
    logging.info(f"  Total docs in MongoDB: {total_docs}")
    logging.info("=" * 60)

    client.close()
    context['task_instance'].xcom_push(key='ingestion_stats', value=stats)
    return stats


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
            raise ValueError(f"Row count check FAILED for {table}: expected >= {min_rows}, got {count}")

    con.close()
    context['task_instance'].xcom_push(key='gold_stats', value=results)
    logging.info("Gold layer validation PASSED")
    return results


def data_quality_check(**context):
    """Run data quality checks on the Gold layer."""
    import duckdb

    con = duckdb.connect(DUCKDB_PATH, read_only=True)
    checks = {}

    orphans = con.execute("""
        SELECT COUNT(*) FROM fact_game_performance f
        LEFT JOIN dim_game g ON f.game_SK = g.game_SK
        WHERE g.game_SK IS NULL
    """).fetchone()[0]
    checks['orphan_facts'] = orphans

    null_pk = con.execute("SELECT COUNT(*) FROM dim_game WHERE game_SK IS NULL").fetchone()[0]
    checks['null_game_sk'] = null_pk

    invalid_scores = con.execute("""
        SELECT COUNT(*) FROM fact_game_performance
        WHERE metacritic_score < 0 OR metacritic_score > 100
    """).fetchone()[0]
    checks['invalid_metacritic'] = invalid_scores

    negative_reviews = con.execute("""
        SELECT COUNT(*) FROM fact_game_performance
        WHERE positive < 0 OR negative < 0
    """).fetchone()[0]
    checks['negative_counts'] = negative_reviews

    for name, value in checks.items():
        logging.info(f"  {name}: {value}")

    con.close()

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

    total_games = con.execute("SELECT COUNT(*) FROM dim_game").fetchone()[0]
    avg_metacritic = con.execute("""
        SELECT ROUND(AVG(metacritic_score), 2)
        FROM fact_game_performance WHERE metacritic_score > 0
    """).fetchone()[0]
    total_positive = con.execute("SELECT SUM(positive) FROM fact_game_performance").fetchone()[0]
    total_negative = con.execute("SELECT SUM(negative) FROM fact_game_performance").fetchone()[0]

    # Pull incremental stats from upstream task
    ingestion_stats = context['task_instance'].xcom_pull(
        task_ids='incremental_ingestion', key='ingestion_stats'
    )

    report = f"""
    ============================================
    STEAM PIPELINE - FULL RUN SUMMARY
    Run date: {context['ds']}
    ============================================
    INCREMENTAL INGESTION:
      Games processed:     {ingestion_stats.get('games_processed', 0) if ingestion_stats else 'N/A'}
      New items ingested:  {ingestion_stats.get('total_new_items', 0) if ingestion_stats else 'N/A'}
      Games with no new:   {ingestion_stats.get('games_skipped_no_new', 0) if ingestion_stats else 'N/A'}
    --------------------------------------------
    GOLD LAYER KPIs:
      Total games:         {total_games:,}
      Avg Metacritic:      {avg_metacritic}
      Total positive:      {total_positive:,}
      Total negative:      {total_negative:,}
      Positive ratio:      {round(total_positive / (total_positive + total_negative) * 100, 2)}%
    ============================================
    """
    logging.info(report)
    con.close()
    return report


# ---------- DAG Definition ----------

with DAG(
    dag_id='steam_full_pipeline',
    default_args=default_args,
    description='Full Steam pipeline: incremental ingestion + Gold validation + DQ checks',
    schedule_interval='@daily',
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=['steam', 'itds344', 'incremental', 'full-pipeline'],
) as dag:

    start = BashOperator(
        task_id='start_pipeline',
        bash_command='echo "Starting full Steam pipeline run at $(date)"',
    )

    incremental = PythonOperator(
        task_id='incremental_ingestion',
        python_callable=incremental_steam_ingestion,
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
        bash_command='echo "Full pipeline completed at $(date)"',
    )

    start >> incremental >> check_gold >> quality_check >> summary >> end