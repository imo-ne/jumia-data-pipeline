from datetime import datetime, timezone
import csv
import hashlib
import html
import os
import re
import unicodedata
import zlib

from minio import Minio
import pandas as pd


import os

client = Minio(
    os.getenv("MINIO_ENDPOINT", "localhost:9000"),
    access_key=os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
    secret_key=os.getenv("MINIO_SECRET_KEY", "minioadmin"),
    secure=os.getenv("MINIO_SECURE", "false").lower() == "true",
)


SILVER_GOLD_CSV_OPTIONS = {
    "sep": ";",
    "index": False,
    "encoding": "utf-8-sig",
    "quoting": csv.QUOTE_MINIMAL,
}


def latest_bronze_csv():
    objects = [
        obj
        for obj in client.list_objects("bronze", prefix="jumia/batch/", recursive=True)
        if obj.object_name.endswith(".csv")
    ]
    if not objects:
        raise Exception("No Bronze CSV file found")

    return max(objects, key=lambda obj: obj.last_modified).object_name


def fix_utf8_mojibake(value):
    if pd.isna(value):
        return None

    value = str(value)
    mojibake_markers = ("\u00c3", "\u00c2", "\u00e2", "\u00f0", "\ufffd")

    for _ in range(3):
        if not any(marker in value for marker in mojibake_markers):
            break

        decoded = None
        for source_encoding in ("cp1252", "latin1"):
            try:
                candidate = value.encode(source_encoding).decode("utf-8")
            except UnicodeError:
                continue

            decoded = candidate
            break

        if decoded is None or decoded == value:
            break

        value = decoded

    return value


def normalize_text(value):
    value = fix_utf8_mojibake(value)
    if value is None:
        return None

    value = html.unescape(value)
    value = unicodedata.normalize("NFC", value)
    value = value.replace('"', "'")
    value = re.sub(r"\s+", " ", value)
    value = value.strip()
    return value or None


def clean_price(value):
    value = normalize_text(value)
    if value is None:
        return None

    value = re.sub(r"(?i)\b(dhs?|mad)\b", "", value)
    value = value.replace("\u00a0", " ").replace(" ", "")

    match = re.search(r"\d[\d,\.]*", value)
    if not match:
        return None

    number = match.group(0)
    if "," in number and "." in number:
        number = number.replace(",", "")
    elif "," in number:
        number = number.replace(",", ".")

    try:
        return round(float(number), 2)
    except ValueError:
        return None


def parse_rating(value):
    value = normalize_text(value)
    if value is None:
        return None

    match = re.search(r"\d+(?:[,.]\d+)?", value)
    if not match:
        return None

    return round(float(match.group(0).replace(",", ".")), 2)


def extract_brand(title):
    brands = ["hp", "dell", "lenovo", "asus", "acer", "apple", "msi"]
    normalized_title = normalize_text(title)
    if normalized_title is None:
        return "UNKNOWN"

    searchable_title = (
        unicodedata.normalize("NFKD", normalized_title)
        .encode("ascii", "ignore")
        .decode("ascii")
        .lower()
    )

    for brand in brands:
        if re.search(rf"\b{re.escape(brand)}\b", searchable_title):
            return brand.upper()

    return "UNKNOWN"


def price_category(price):
    if price < 3000:
        return "LOW"
    if price < 7000:
        return "MEDIUM"
    return "HIGH"


def build_product_id(row):
    key = "|".join(
        [
            str(row.get("url") or ""),
            str(row.get("title") or ""),
        ]
    )
    return hashlib.sha1(key.encode("utf-8")).hexdigest()


def stable_int_id(value):
    normalized_value = normalize_text(value) or "UNKNOWN"
    return zlib.crc32(normalized_value.encode("utf-8")) & 0x7FFFFFFF


def build_silver(bronze_df):
    for column in ["title", "price", "old_price", "rating", "url"]:
        if column not in bronze_df.columns:
            bronze_df[column] = None

    silver = pd.DataFrame()
    silver["title"] = bronze_df["title"].apply(normalize_text)
    silver["url"] = bronze_df["url"].apply(normalize_text)
    silver["price"] = bronze_df["price"].apply(clean_price)
    silver["old_price"] = bronze_df["old_price"].apply(clean_price)
    silver["currency"] = "MAD"
    silver["rating"] = bronze_df["rating"].apply(parse_rating)

    silver = silver.dropna(subset=["title", "price"])
    silver = silver.drop_duplicates(subset=["title", "url", "price"])
    silver = silver[silver["price"] > 0].copy()
    silver.loc[silver["old_price"] <= silver["price"], "old_price"] = None

    silver["brand"] = silver["title"].apply(extract_brand)
    silver["is_promotion"] = silver["old_price"].notna()
    silver["discount_amount"] = (
        silver["old_price"] - silver["price"]
    ).where(silver["is_promotion"], 0).round(2)
    silver["discount_percentage"] = (
        (silver["discount_amount"] / silver["old_price"]) * 100
    ).where(silver["is_promotion"], 0).round(2)
    silver["price_category"] = silver["price"].apply(price_category)
    silver["product_id"] = silver.apply(build_product_id, axis=1)
    silver["source"] = "change-me"
    silver["processed_at_utc"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    return silver[
        [
            "product_id",
            "title",
            "brand",
            "price",
            "old_price",
            "currency",
            "rating",
            "url",
            "is_promotion",
            "discount_amount",
            "discount_percentage",
            "price_category",
            "source",
            "processed_at_utc",
        ]
    ]


def read_bronze_csv(local_file):
    for encoding in ("utf-8-sig", "utf-8", "cp1252", "latin1"):
        try:
            return pd.read_csv(local_file, encoding=encoding, sep=",")
        except UnicodeDecodeError:
            continue

    return pd.read_csv(local_file, encoding="latin1", sep=",")


def prepare_for_csv(dataframe):
    export_df = dataframe.copy()

    for column in export_df.columns:
        if export_df[column].dtype == "object":
            export_df[column] = export_df[column].apply(normalize_text)
            export_df[column] = export_df[column].apply(
                lambda value: value.replace(";", ",") if isinstance(value, str) else value
            )

    return export_df


def upload_csv(bucket, object_name, dataframe, local_file):
    export_df = prepare_for_csv(dataframe)
    export_df.to_csv(local_file, **SILVER_GOLD_CSV_OPTIONS)
    client.fput_object(bucket, object_name, local_file)


def build_gold_tables(silver):
    gold = silver.copy()
    gold["brand"] = gold["brand"].fillna("UNKNOWN")
    gold["price_category"] = gold["price_category"].fillna("UNKNOWN")
    gold["brand_id"] = gold["brand"].apply(stable_int_id)
    gold["category_id"] = gold["price_category"].apply(stable_int_id)

    processed_dates = pd.to_datetime(gold["processed_at_utc"], utc=True, errors="coerce")
    processed_dates = processed_dates.fillna(pd.Timestamp.now(tz=timezone.utc))
    gold["date"] = processed_dates.dt.date
    gold["date_id"] = processed_dates.dt.strftime("%Y%m%d").astype(int)

    dim_brand = (
        gold[["brand_id", "brand"]]
        .drop_duplicates()
        .sort_values("brand")
        .rename(columns={"brand": "brand_name"})
        .reset_index(drop=True)
    )

    dim_price_category = (
        gold[["category_id", "price_category"]]
        .drop_duplicates()
        .sort_values("category_id")
        .rename(columns={"price_category": "category_name"})
        .reset_index(drop=True)
    )
    category_order = {"LOW": 1, "MEDIUM": 2, "HIGH": 3, "UNKNOWN": 99}
    dim_price_category["category_order"] = dim_price_category["category_name"].map(
        category_order
    ).fillna(99).astype(int)

    dim_date = (
        gold[["date_id", "date"]]
        .drop_duplicates()
        .sort_values("date_id")
        .reset_index(drop=True)
    )
    dim_date["date"] = pd.to_datetime(dim_date["date"])
    dim_date["year"] = dim_date["date"].dt.year
    dim_date["quarter"] = dim_date["date"].dt.quarter
    dim_date["month"] = dim_date["date"].dt.month
    dim_date["day"] = dim_date["date"].dt.day
    dim_date["day_name"] = dim_date["date"].dt.day_name()
    dim_date["date"] = dim_date["date"].dt.strftime("%Y-%m-%d")

    fact_products = gold[
        [
            "product_id",
            "brand_id",
            "category_id",
            "date_id",
            "title",
            "url",
            "source",
            "currency",
            "price",
            "old_price",
            "is_promotion",
            "discount_amount",
            "discount_percentage",
            "rating",
        ]
    ].rename(columns={"title": "product_title", "url": "product_url"})

    return {
        "dim_brand.csv": dim_brand,
        "dim_price_category.csv": dim_price_category,
        "dim_date.csv": dim_date,
        "fact_products.csv": fact_products,
    }


os.makedirs("tmp", exist_ok=True)

latest_object = latest_bronze_csv()
print("Reading Bronze file:", latest_object)

bronze_local = "tmp/bronze_latest.csv"
client.fget_object("bronze", latest_object, bronze_local)

bronze_df = read_bronze_csv(bronze_local)
silver_df = build_silver(bronze_df)

upload_csv("silver", "jumia/products_silver.csv", silver_df, "tmp/jumia_products_silver.csv")
print("Silver uploaded: silver/jumia/products_silver.csv")

gold_tables = build_gold_tables(silver_df)
for file_name, table in gold_tables.items():
    upload_csv("gold", f"jumia/{file_name}", table, f"tmp/jumia_{file_name}")

print("Gold uploaded successfully")
print("Transformation completed successfully")
