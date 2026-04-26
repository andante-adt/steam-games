import requests
import json
import time
import pandas as pd
from datetime import datetime

# อ่าน appID จาก metadata
df = pd.read_parquet("steam_metadata.parquet")
app_ids = df["appID"].dropna().unique()[:500]

print(f"Fetching news for {len(app_ids)} games...")

results = []
success = 0
failed = 0

for appid in app_ids:
    try:
        url = f"http://api.steampowered.com/ISteamNews/GetNewsForApp/v0002/?appid={appid}&count=5&format=json"
        response = requests.get(url, timeout=10)
        data = response.json()
        news_items = data.get("appnews", {}).get("newsitems", [])

        doc = {
            "appid": str(appid),
            "news_count": len(news_items),
            "news_items": news_items,
            "loaded_at": datetime.now().isoformat(),
            "source": "steam_web_api"
        }
        results.append(doc)
        success += 1
        if success % 50 == 0:
            print(f"Progress: {success} done...")

    except Exception as e:
        failed += 1

    time.sleep(0.3)

# บันทึกเป็น JSON file
with open("steam_api_data.json", "w", encoding="utf-8") as f:
    json.dump(results, f, ensure_ascii=False)

print(f"Done. Success: {success}, Failed: {failed}")
print(f"Saved to steam_api_data.json")