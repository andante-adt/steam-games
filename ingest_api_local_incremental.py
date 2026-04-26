"""
Steam API Incremental Ingestion
ITDS344 Final Project | Mahidol University | Semester 2/2568

This script performs INCREMENTAL loading of Steam news from the Steam Web API
into MongoDB with IDEMPOTENCY guarantees.

Incremental strategy:
- Each game has a `last_news_date` watermark stored in MongoDB
- On each run, only news articles published AFTER the watermark are fetched
- News items are UPSERTED by `gid` (Steam's unique news article ID)
  -> Running the same pipeline multiple times produces the same result (idempotent)
- First run: loads all available news (up to API limit)
- Subsequent runs: only loads NEW news items since last run

Usage (Windows VS Code terminal):
    python ingest_api_local_incremental.py
"""

import requests
import pandas as pd
import time
import logging
from datetime import datetime, timezone
from pymongo import MongoClient, UpdateOne, ASCENDING

# ---------- Configuration ----------

METADATA_PATH = "steam_metadata.parquet"
MAX_GAMES = 500                # Same as original script for fair comparison
NEWS_PER_GAME = 10             # Slightly higher to catch more incremental items
API_TIMEOUT = 10
SLEEP_BETWEEN_CALLS = 0.3      # Rate limiting: ~3 req/sec

# MongoDB config
MONGO_URI = "mongodb://localhost:27017/"
MONGO_DB = "steam_project"
COLLECTION_NEWS = "bronze_steam_news"         # Per-news-item collection (for upsert)
COLLECTION_WATERMARK = "ingestion_watermark"  # Tracks last run per game

# Logging setup
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
log = logging.getLogger(__name__)


# ---------- MongoDB Helpers ----------

def get_mongo_client():
    """Connect to MongoDB and return client."""
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    # Trigger connection to verify
    client.admin.command("ping")
    log.info("Connected to MongoDB at %s", MONGO_URI)
    return client


def setup_indexes(db):
    """Create indexes for fast upsert and lookups.
    Running this multiple times is safe - create_index is idempotent."""
    db[COLLECTION_NEWS].create_index([("gid", ASCENDING)], unique=True)
    db[COLLECTION_NEWS].create_index([("appid", ASCENDING)])
    db[COLLECTION_NEWS].create_index([("date", ASCENDING)])
    db[COLLECTION_WATERMARK].create_index([("appid", ASCENDING)], unique=True)
    log.info("Indexes ensured on MongoDB collections")


def get_last_news_date(db, appid: str) -> int:
    """Return the Unix timestamp of the last news article we've ingested
    for this game, or 0 if we've never ingested for this game.
    """
    doc = db[COLLECTION_WATERMARK].find_one({"appid": appid})
    if doc is None:
        return 0
    return doc.get("last_news_date", 0)


def update_watermark(db, appid: str, latest_date: int, items_added: int):
    """Update the watermark for this game after successful ingestion."""
    db[COLLECTION_WATERMARK].update_one(
        {"appid": appid},
        {
            "$set": {
                "appid": appid,
                "last_news_date": latest_date,
                "last_run_at": datetime.now(timezone.utc).isoformat(),
            },
            "$inc": {
                "total_items_ingested": items_added,
                "total_runs": 1,
            },
        },
        upsert=True,
    )


# ---------- Steam API ----------

def fetch_news_for_game(appid: str) -> list:
    """Call the Steam Web API and return a list of news items."""
    url = (
        f"http://api.steampowered.com/ISteamNews/GetNewsForApp/v0002/"
        f"?appid={appid}&count={NEWS_PER_GAME}&format=json"
    )
    response = requests.get(url, timeout=API_TIMEOUT)
    response.raise_for_status()
    data = response.json()
    return data.get("appnews", {}).get("newsitems", [])


def filter_new_items(news_items: list, watermark: int) -> list:
    """Keep only items newer than the watermark timestamp.
    If watermark == 0 (first run), all items are considered new."""
    return [item for item in news_items if item.get("date", 0) > watermark]


# ---------- Main ingestion loop ----------

def run_incremental_ingestion():
    log.info("=" * 60)
    log.info("STEAM API INCREMENTAL INGESTION")
    log.info("Run started at %s", datetime.now(timezone.utc).isoformat())
    log.info("=" * 60)

    # Load list of games to process
    df = pd.read_parquet(METADATA_PATH)
    app_ids = [str(a) for a in df["appID"].dropna().unique()[:MAX_GAMES]]
    log.info("Loaded %d app IDs from %s", len(app_ids), METADATA_PATH)

    client = get_mongo_client()
    db = client[MONGO_DB]
    setup_indexes(db)

    # Stats for the run
    stats = {
        "games_processed": 0,
        "games_with_new_items": 0,
        "games_skipped_no_new": 0,
        "games_failed": 0,
        "total_items_upserted": 0,
        "total_new_items": 0,
        "total_duplicate_items": 0,  # Items that were already in MongoDB
    }

    for idx, appid in enumerate(app_ids, start=1):
        try:
            # Step 1: Check the watermark
            watermark = get_last_news_date(db, appid)

            # Step 2: Fetch from Steam API
            news_items = fetch_news_for_game(appid)

            # Step 3: Keep only new items (incremental filter)
            new_items = filter_new_items(news_items, watermark)

            if not new_items:
                stats["games_skipped_no_new"] += 1
                stats["games_processed"] += 1
                continue

            # Step 4: Upsert each item by gid (idempotency guarantee)
            # If the same gid is processed twice, it updates - doesn't duplicate
            ingested_at = datetime.now(timezone.utc).isoformat()
            operations = []
            for item in new_items:
                operations.append(
                    UpdateOne(
                        {"gid": item["gid"]},
                        {
                            "$set": {
                                "gid": item["gid"],
                                "appid": appid,
                                "title": item.get("title"),
                                "url": item.get("url"),
                                "author": item.get("author"),
                                "contents": item.get("contents"),
                                "feedlabel": item.get("feedlabel"),
                                "date": item.get("date"),
                                "feedname": item.get("feedname"),
                                "ingested_at": ingested_at,
                                "source": "steam_web_api",
                            }
                        },
                        upsert=True,
                    )
                )

            result = db[COLLECTION_NEWS].bulk_write(operations, ordered=False)

            # Step 5: Update the watermark to the latest date seen
            latest_date = max(item["date"] for item in new_items)
            update_watermark(db, appid, latest_date, len(new_items))

            # Tally stats
            stats["games_with_new_items"] += 1
            stats["games_processed"] += 1
            stats["total_new_items"] += len(new_items)
            stats["total_items_upserted"] += (
                result.upserted_count + result.modified_count
            )
            stats["total_duplicate_items"] += result.modified_count

            if idx % 50 == 0:
                log.info(
                    "Progress: %d/%d | new items: %d | games with updates: %d",
                    idx, len(app_ids),
                    stats["total_new_items"],
                    stats["games_with_new_items"],
                )

        except requests.exceptions.RequestException as e:
            log.warning("API error for appid=%s: %s", appid, e)
            stats["games_failed"] += 1
        except Exception as e:
            log.error("Unexpected error for appid=%s: %s", appid, e)
            stats["games_failed"] += 1

        time.sleep(SLEEP_BETWEEN_CALLS)

    # ---------- Final Report ----------
    log.info("=" * 60)
    log.info("INGESTION COMPLETE")
    log.info("=" * 60)
    log.info("Games processed:             %d", stats["games_processed"])
    log.info("Games with new items:        %d", stats["games_with_new_items"])
    log.info("Games skipped (no new):      %d", stats["games_skipped_no_new"])
    log.info("Games failed:                %d", stats["games_failed"])
    log.info("Total new items found:       %d", stats["total_new_items"])
    log.info("Total items upserted:        %d", stats["total_items_upserted"])
    log.info("Duplicate items (idempotent):%d", stats["total_duplicate_items"])
    log.info("=" * 60)

    # Total documents in MongoDB after this run
    total_docs = db[COLLECTION_NEWS].count_documents({})
    log.info("Total documents in %s: %d", COLLECTION_NEWS, total_docs)

    client.close()
    return stats


if __name__ == "__main__":
    run_incremental_ingestion()