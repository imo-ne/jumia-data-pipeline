from minio import Minio
from datetime import datetime
import os
import requests
from bs4 import BeautifulSoup
import pandas as pd
import time
client = Minio(
    "host.docker.internal:9000",
    access_key="minioadmin",
    secret_key="minioadmin",
    secure=False
)
base_url = "https://www.jumia.ma/catalog/?q=laptop&page={}"

headers = {
    "User-Agent": "Mozilla/5.0",
    "Accept-Language": "fr-FR,fr;q=0.9,en;q=0.8"
}

products = []

for page in range(1, 11):  # 👈 change number of pages here
    url = base_url.format(page)
    print("Scraping page:", page)

    response = requests.get(url, headers=headers)
    soup = BeautifulSoup(response.text, "html.parser")

    items = soup.select("article.prd")

    for item in items:
        title = item.select_one(".name")
        price = item.select_one(".prc")
        old_price = item.select_one(".old")
        rating = item.select_one(".stars")
        link = item.select_one("a.core")

        products.append({
            "title": title.get_text(strip=True) if title else None,
            "price": price.get_text(strip=True) if price else None,
            "old_price": old_price.get_text(strip=True) if old_price else None,
            "rating": rating.get_text(strip=True) if rating else None,
            "url": "https://www.jumia.ma" + link["href"] if link else None
        })

    time.sleep(2)  # to avoid blocking

df = pd.DataFrame(products)

df.to_csv("jumia_products_all.csv", index=False, encoding="utf-8")

print(df.head())
print("Total products:", len(df))

##upload to minio bronze
from datetime import datetime
####batch
timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

local_file = f"jumia_products_{timestamp}.csv"
object_name = f"jumia/batch/{local_file}"

df.to_csv(local_file, index=False, encoding="utf-8")

client.fput_object(
    "bronze",
    object_name,
    local_file
)

print("Batch uploaded:", object_name)


###stream

import json

for i, product in enumerate(products):
    event_name = f"jumia/streaming/product_event_{timestamp}_{i}.json"

    with open("event.json", "w", encoding="utf-8") as f:
        json.dump(product, f, ensure_ascii=False, indent=2)

    client.fput_object(
        "bronze",
        event_name,
        "event.json"
    )

print("Streaming events uploaded")
