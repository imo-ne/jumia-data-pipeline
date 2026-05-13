from datetime import datetime
import csv
import html
import json
import re
import time
import unicodedata
from bs4 import BeautifulSoup
from minio import Minio
import pandas as pd
import requests


import os

client = Minio(
    os.getenv("MINIO_ENDPOINT", "localhost:9000"),
    access_key=os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
    secret_key=os.getenv("MINIO_SECRET_KEY", "minioadmin"),
    secure=os.getenv("MINIO_SECURE", "false").lower() == "true",
)

base_url = "https://www.jumia.ma/catalog/?q=laptop&page={}"

headers = {
    "User-Agent": "Mozilla/5.0",
    "Accept-Language": "fr-FR,fr;q=0.9,en;q=0.8",
}


def clean_scraped_text(value):
    if value is None:
        return None

    value = html.unescape(value)
    value = unicodedata.normalize("NFC", value)
    value = re.sub(r"\s+", " ", value)
    return value.strip()


products = []

for page in range(1, 11):
    url = base_url.format(page)
    print("Scraping page:", page)

    response = requests.get(url, headers=headers, timeout=30)
    response.raise_for_status()
    response.encoding = "utf-8"
    soup = BeautifulSoup(response.text, "html.parser")

    items = soup.select("article.prd")

    for item in items:
        title = item.select_one(".name")
        price = item.select_one(".prc")
        old_price = item.select_one(".old")
        rating = item.select_one(".stars")
        link = item.select_one("a.core")

        products.append(
            {
                "title": clean_scraped_text(title.get_text(" ", strip=True)) if title else None,
                "price": clean_scraped_text(price.get_text(" ", strip=True)) if price else None,
                "old_price": clean_scraped_text(old_price.get_text(" ", strip=True)) if old_price else None,
                "rating": clean_scraped_text(rating.get_text(" ", strip=True)) if rating else None,
                "url": "https://www.jumia.ma" + link["href"] if link else None,
            }
        )

    time.sleep(2)

df = pd.DataFrame(products)

df.to_csv("jumia_products_all.csv", index=False, encoding="utf-8-sig", quoting=csv.QUOTE_MINIMAL)

print(df.head())
print("Total products:", len(df))

# Upload batch data to Bronze.
timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

local_file = f"jumia_products_{timestamp}.csv"
object_name = f"jumia/batch/{local_file}"

df.to_csv(local_file, index=False, encoding="utf-8-sig", quoting=csv.QUOTE_MINIMAL)

client.fput_object(
    "bronze",
    object_name,
    local_file,
)

print("Batch uploaded:", object_name)

# Upload event-style data to Bronze.
for i, product in enumerate(products):
    event_name = f"jumia/streaming/product_event_{timestamp}_{i}.json"

    with open("event.json", "w", encoding="utf-8") as f:
        json.dump(product, f, ensure_ascii=False, indent=2)

    client.fput_object(
        "bronze",
        event_name,
        "event.json",
    )

print("Streaming events uploaded")
