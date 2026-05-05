from minio import Minio
import pandas as pd
import os


client = Minio(
    "host.docker.internal:9000",
    access_key="minioadmin",
    secret_key="minioadmin",
    secure=False
)

# READ LATEST BRONZE FILE

objects = client.list_objects(
    "bronze",
    prefix="jumia/batch/",
    recursive=True
)

latest_object = None

for obj in objects:
    if obj.object_name.endswith(".csv"):
        latest_object = obj.object_name

if latest_object is None:
    raise Exception("No Bronze CSV file found")

print("Reading Bronze file:", latest_object)

os.makedirs("tmp", exist_ok=True)

bronze_local = "tmp/bronze_latest.csv"

client.fget_object(
    "bronze",
    latest_object,
    bronze_local
)

df = pd.read_csv(bronze_local)

# SILVER: contains step 5 as well 

df = df.drop_duplicates()
df = df.dropna(subset=["title", "price"])

def clean_price(value):
    if pd.isna(value):
        return None

    value = str(value)
    value = value.replace("Dhs", "")
    value = value.replace(",", "")
    value = value.strip()

    try:
        return float(value)
    except:
        return None

df["price_clean"] = df["price"].apply(clean_price)
df["old_price_clean"] = df["old_price"].apply(clean_price)

df = df[df["price_clean"].notna()]

df["is_promotion"] = df["old_price_clean"].notna()

df["discount_amount"] = df["old_price_clean"] - df["price_clean"]
df["discount_amount"] = df["discount_amount"].fillna(0)

df["discount_percentage"] = (
    (df["discount_amount"] / df["old_price_clean"]) * 100
).round(2)

df["discount_percentage"] = df["discount_percentage"].fillna(0)

df["title_clean"] = (
    df["title"]
    .astype(str)
    .str.lower()
    .str.replace(r"[^a-zA-Z0-9À-ÿ\s]", "", regex=True)
    .str.strip()
)

def extract_brand(title):
    brands = ["hp", "dell", "lenovo", "asus", "acer", "apple", "msi"]

    title = str(title).lower()

    for brand in brands:
        if brand in title:
            return brand.upper()

    return "UNKNOWN"

df["brand"] = df["title_clean"].apply(extract_brand)

def price_category(price):
    if price < 3000:
        return "Low"
    elif price < 7000:
        return "Medium"
    else:
        return "High"

df["price_category"] = df["price_clean"].apply(price_category)

# Save Silver file locally
silver_file = "tmp/jumia_products_silver.csv"

df.to_csv(
    silver_file,
    index=False,
    encoding="utf-8"
)

client.fput_object(
    "silver",
    "jumia/products_silver.csv",
    silver_file
)

print("Silver uploaded: silver/jumia/products_silver.csv")

# GOLD:

# 1. General summary
df_summary = pd.DataFrame({
    "total_products": [len(df)],
    "average_price": [round(df["price_clean"].mean(), 2)],
    "min_price": [df["price_clean"].min()],
    "max_price": [df["price_clean"].max()],
    "promotion_products": [int(df["is_promotion"].sum())],
    "average_discount_percentage": [round(df["discount_percentage"].mean(), 2)]
})

gold_summary_file = "tmp/jumia_gold_summary.csv"

df_summary.to_csv(
    gold_summary_file,
    index=False,
    encoding="utf-8"
)

client.fput_object(
    "gold",
    "jumia/gold_summary.csv",
    gold_summary_file
)

# 2. Top expensive products
df_top_expensive = df.sort_values(
    by="price_clean",
    ascending=False
).head(10)

gold_top_file = "tmp/jumia_top_expensive.csv"

df_top_expensive.to_csv(
    gold_top_file,
    index=False,
    encoding="utf-8"
)

client.fput_object(
    "gold",
    "jumia/top_expensive_products.csv",
    gold_top_file
)

# 3. Products by brand
df_brand = (
    df.groupby("brand")
    .agg(
        total_products=("title", "count"),
        average_price=("price_clean", "mean"),
        min_price=("price_clean", "min"),
        max_price=("price_clean", "max")
    )
    .reset_index()
)

df_brand["average_price"] = df_brand["average_price"].round(2)

gold_brand_file = "tmp/jumia_products_by_brand.csv"

df_brand.to_csv(
    gold_brand_file,
    index=False,
    encoding="utf-8"
)

client.fput_object(
    "gold",
    "jumia/products_by_brand.csv",
    gold_brand_file
)

# 4. Products by price category
df_price_category = (
    df.groupby("price_category")
    .agg(
        total_products=("title", "count"),
        average_price=("price_clean", "mean")
    )
    .reset_index()
)

df_price_category["average_price"] = df_price_category["average_price"].round(2)

gold_category_file = "tmp/jumia_products_by_price_category.csv"

df_price_category.to_csv(
    gold_category_file,
    index=False,
    encoding="utf-8"
)

client.fput_object(
    "gold",
    "jumia/products_by_price_category.csv",
    gold_category_file
)

# 5. Top promotions
df_top_promotions = df.sort_values(
    by="discount_percentage",
    ascending=False
).head(10)

gold_promotions_file = "tmp/jumia_top_promotions.csv"

df_top_promotions.to_csv(
    gold_promotions_file,
    index=False,
    encoding="utf-8"
)

client.fput_object(
    "gold",
    "jumia/top_promotions.csv",
    gold_promotions_file
)

print("Gold uploaded successfully")
print("Transformation completed successfully")