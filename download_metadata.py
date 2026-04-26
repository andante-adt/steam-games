import pandas as pd

url = "https://huggingface.co/datasets/FronkonGames/steam-games-dataset/resolve/main/data/train-00000-of-00001.parquet"

print("Downloading...")
df = pd.read_parquet(url)
df.to_parquet("steam_metadata.parquet", index=False)
print(f"Done: {len(df)} rows saved")