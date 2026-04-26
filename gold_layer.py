import duckdb
import pandas as pd
import json
from datetime import date

# Connect to DuckDB
con = duckdb.connect("steam_gold.duckdb")

print("=== Loading Bronze data ===")

# Load HuggingFace metadata
df_meta = pd.read_parquet("steam_metadata.parquet")
df_meta["appID"] = df_meta["appID"].astype(str)
print(f"Metadata: {len(df_meta)} rows")

# Load Steam API data
with open("steam_api_data.json", "r", encoding="utf-8") as f:
    api_data = json.load(f)
df_api = pd.DataFrame([{
    "appid": d["appid"],
    "news_count": d["news_count"],
    "loaded_at": d["loaded_at"]
} for d in api_data])
print(f"API data: {len(df_api)} rows")

# Load Pig Silver output
print("Loading Silver reviews (this may take a while)...")
silver_parts = []
import glob
for part in glob.glob("steam_reviews_clean_v3/part-r-*"):
    df_part = pd.read_csv(part, sep="\t", header=None,
                          names=["app_id", "app_name", "review_text", "sentiment", "review_votes"],
                          on_bad_lines="skip")
    silver_parts.append(df_part)
df_reviews = pd.concat(silver_parts, ignore_index=True)
df_reviews["app_id"] = df_reviews["app_id"].astype(str)
print(f"Reviews: {len(df_reviews)} rows")

print("\n=== Building Gold Layer ===")

# Register dataframes
con.register("meta", df_meta)
con.register("api", df_api)
con.register("reviews", df_reviews)

# dim_game
con.execute("""
CREATE OR REPLACE TABLE dim_game AS
SELECT
    ROW_NUMBER() OVER () AS game_SK,
    appID AS appID_BK,
    name,
    CAST(release_date AS VARCHAR) AS release_date,
    CAST(price AS DOUBLE) AS price,
    CAST(required_age AS INTEGER) AS required_age,
    CAST(windows AS BOOLEAN) AS windows,
    CAST(mac AS BOOLEAN) AS mac,
    CAST(linux AS BOOLEAN) AS linux
FROM meta
WHERE appID IS NOT NULL
""")
print(f"dim_game: {con.execute('SELECT COUNT(*) FROM dim_game').fetchone()[0]} rows")

# dim_date
con.execute("""
CREATE OR REPLACE TABLE dim_date AS
SELECT
    ROW_NUMBER() OVER () AS date_SK,
    CAST(collected_date AS DATE) AS date,
    YEAR(CAST(collected_date AS DATE)) AS year,
    MONTH(CAST(collected_date AS DATE)) AS month,
    QUARTER(CAST(collected_date AS DATE)) AS quarter,
    DAYOFWEEK(CAST(collected_date AS DATE)) AS day_of_week
FROM (SELECT DISTINCT CURRENT_DATE AS collected_date)
""")
print(f"dim_date: {con.execute('SELECT COUNT(*) FROM dim_date').fetchone()[0]} rows")

# dim_genre (explode genres list)
con.execute("""
CREATE OR REPLACE TABLE dim_genre AS
SELECT
    ROW_NUMBER() OVER () AS genre_SK,
    genre_id,
    genre_id AS genre_name
FROM (
    SELECT DISTINCT UNNEST(genres) AS genre_id
    FROM meta
    WHERE genres IS NOT NULL
)
WHERE genre_id IS NOT NULL
""")
print(f"dim_genre: {con.execute('SELECT COUNT(*) FROM dim_genre').fetchone()[0]} rows")

# dim_developer
con.execute("""
CREATE OR REPLACE TABLE dim_developer AS
SELECT
    ROW_NUMBER() OVER () AS developer_SK,
    developer_name,
    publisher_name
FROM (
    SELECT DISTINCT
        UNNEST(developers) AS developer_name,
        UNNEST(publishers) AS publisher_name
    FROM meta
    WHERE developers IS NOT NULL
)
WHERE developer_name IS NOT NULL
""")
print(f"dim_developer: {con.execute('SELECT COUNT(*) FROM dim_developer').fetchone()[0]} rows")

# Review summary per game
con.execute("""
CREATE OR REPLACE TEMP VIEW review_summary AS
SELECT
    app_id,
    COUNT(*) AS total_reviews,
    SUM(CASE WHEN sentiment = 'recommended' THEN 1 ELSE 0 END) AS recommended_count,
    SUM(CASE WHEN sentiment = 'not_recommended' THEN 1 ELSE 0 END) AS not_recommended_count
FROM reviews
GROUP BY app_id
""")

# fact_game_performance
con.execute("""
CREATE OR REPLACE TABLE fact_game_performance AS
SELECT
    ROW_NUMBER() OVER () AS fact_id,
    g.game_SK,
    d.date_SK,
    CAST(m.positive AS INTEGER) AS positive,
    CAST(m.negative AS INTEGER) AS negative,
    m.estimated_owners,
    CAST(m.peak_ccu AS INTEGER) AS peak_ccu,
    CAST(m.price AS DOUBLE) AS price,
    CAST(m.average_playtime_forever AS INTEGER) AS average_playtime,
    COALESCE(a.news_count, 0) AS news_count,
    CAST(m.metacritic_score AS INTEGER) AS metacritic_score,
    CURRENT_DATE AS collected_date
FROM meta m
JOIN dim_game g ON m.appID = g.appID_BK
CROSS JOIN dim_date d
LEFT JOIN api a ON m.appID = a.appid
WHERE m.appID IS NOT NULL
""")
print(f"fact_game_performance: {con.execute('SELECT COUNT(*) FROM fact_game_performance').fetchone()[0]} rows")

print("\n=== Gold Layer Complete ===")
print("Saved to steam_gold.duckdb")

con.close()