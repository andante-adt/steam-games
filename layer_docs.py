import duckdb
import pandas as pd
import json
from glob import glob

print("=" * 60)
print("BRONZE LAYER - Sample Data")
print("=" * 60)

# Bronze 1: HuggingFace Metadata
print("\n[Bronze 1] HuggingFace Steam Metadata (steam_metadata.parquet)")
df_meta = pd.read_parquet("steam_metadata.parquet")
print(f"Total rows: {len(df_meta)}")
print(f"Columns: {list(df_meta.columns)}")
print(df_meta[["appID", "name", "price", "positive", "negative"]].head(3))

# Bronze 2: MongoDB Steam API
print("\n[Bronze 2] Steam API News (steam_api_data.json)")
with open("steam_api_data.json", "r", encoding="utf-8") as f:
    api_data = json.load(f)
print(f"Total documents: {len(api_data)}")
print(f"Sample document keys: {list(api_data[0].keys())}")
for doc in api_data[:3]:
    print(f"  appid: {doc['appid']}, news_count: {doc['news_count']}")

# Bronze 3: Kaggle Reviews (Silver input)
print("\n[Bronze 3] Kaggle Steam Reviews (raw CSV sample)")
df_raw = pd.read_csv(
    "steam_reviews_clean_v3/part-r-00000",
    sep="\t", header=None,
    names=["app_id", "app_name", "review_text", "sentiment", "review_votes"],
    nrows=3
)
print(f"Sample rows:")
print(df_raw[["app_id", "app_name", "sentiment", "review_votes"]])

print("\n" + "=" * 60)
print("SILVER LAYER - Sample Data (Pig Output)")
print("=" * 60)

parts = glob("steam_reviews_clean_v3/part-r-*")
total = 0
for p in parts:
    df = pd.read_csv(p, sep="\t", header=None,
                     names=["app_id", "app_name", "review_text", "sentiment", "review_votes"],
                     on_bad_lines="skip")
    total += len(df)

print(f"Total rows after Pig transformation: {total}")
print(f"Sentiment values: recommended / not_recommended")

df_sample = pd.read_csv(
    "steam_reviews_clean_v3/part-r-00000",
    sep="\t", header=None,
    names=["app_id", "app_name", "review_text", "sentiment", "review_votes"],
    nrows=5
)
print(df_sample[["app_id", "app_name", "sentiment", "review_votes"]])

print("\n" + "=" * 60)
print("GOLD LAYER - Sample Data (DuckDB Star Schema)")
print("=" * 60)

con = duckdb.connect("steam_gold.duckdb")

print("\n[dim_game]")
print(con.execute("SELECT * FROM dim_game LIMIT 3").df())

print("\n[dim_genre]")
print(con.execute("SELECT * FROM dim_genre LIMIT 5").df())

print("\n[dim_developer]")
print(con.execute("SELECT * FROM dim_developer LIMIT 3").df())

print("\n[dim_date]")
print(con.execute("SELECT * FROM dim_date").df())

print("\n[fact_game_performance]")
print(con.execute("""
    SELECT f.fact_id, dg.name, f.positive, f.negative, 
           f.price, f.news_count, f.average_playtime
    FROM fact_game_performance f
    JOIN dim_game dg ON f.game_SK = dg.game_SK
    LIMIT 5
""").df())

print("\n[Row counts per table]")
for table in ["dim_game", "dim_genre", "dim_developer", "dim_date", "fact_game_performance"]:
    count = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    print(f"  {table}: {count:,} rows")

con.close()
print("\nDone.")