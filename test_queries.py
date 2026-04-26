import duckdb

con = duckdb.connect("steam_gold.duckdb")

print("=== Top 10 games by positive reviews ===")
print(con.execute("""
    SELECT dg.name, f.positive, f.negative, f.price, f.news_count
    FROM fact_game_performance f
    JOIN dim_game dg ON f.game_SK = dg.game_SK
    ORDER BY f.positive DESC
    LIMIT 10
""").df())

print("\n=== Games with most news updates ===")
print(con.execute("""
    SELECT dg.name, f.news_count, f.positive
    FROM fact_game_performance f
    JOIN dim_game dg ON f.game_SK = dg.game_SK
    WHERE f.news_count > 0
    ORDER BY f.news_count DESC
    LIMIT 10
""").df())

print("\n=== Free vs Paid games average reviews ===")
print(con.execute("""
    SELECT
        CASE WHEN price = 0 THEN 'Free' ELSE 'Paid' END AS type,
        COUNT(*) AS total_games,
        AVG(positive) AS avg_positive,
        AVG(negative) AS avg_negative
    FROM fact_game_performance
    GROUP BY type
""").df())

con.close()