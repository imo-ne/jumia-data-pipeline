import os
from pathlib import Path

from minio import Minio
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values


MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "host.docker.internal:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_SECURE = os.getenv("MINIO_SECURE", "false").lower() == "true"
GOLD_BUCKET = os.getenv("GOLD_BUCKET", "gold")
GOLD_PREFIX = os.getenv("GOLD_PREFIX", "change-me")

DW_CONFIG = {
    "host": os.getenv("DW_HOST", "postgres"),
    "port": int(os.getenv("DW_PORT", "5432")),
    "dbname": os.getenv("DW_DATABASE", "jumia_dw"),
    "user": os.getenv("DW_USER", "change-me"),
    "password": os.getenv("DW_PASSWORD", "change-me"),
}

SQL_FILE = Path(os.getenv("DW_SQL_FILE", "/opt/airflow/sql/create_datawarehouse.sql"))
LOCAL_DIR = Path("tmp/warehouse")

GOLD_FILES = {
    "dim_brand": "dim_brand.csv",
    "dim_price_category": "dim_price_category.csv",
    "dim_date": "dim_date.csv",
    "fact_products": "fact_products.csv",
}


def minio_client():
    return Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=MINIO_SECURE,
    )


def connect_dw():
    return psycopg2.connect(**DW_CONFIG)


def create_tables(connection):
    sql = SQL_FILE.read_text(encoding="utf-8")
    with connection.cursor() as cursor:
        cursor.execute(sql)
    connection.commit()


def download_gold_files(client):
    LOCAL_DIR.mkdir(parents=True, exist_ok=True)
    local_files = {}

    for table_name, file_name in GOLD_FILES.items():
        object_name = f"{GOLD_PREFIX}/{file_name}"
        local_file = LOCAL_DIR / file_name
        client.fget_object(GOLD_BUCKET, object_name, str(local_file))
        local_files[table_name] = local_file
        print(f"Downloaded Gold file: {GOLD_BUCKET}/{object_name}")

    return local_files


def read_gold_csv(local_file):
    return pd.read_csv(local_file, sep=";", encoding="utf-8-sig")


def clean_value(value):
    if pd.isna(value):
        return None
    if hasattr(value, "item"):
        return value.item()
    return value


def rows_from_dataframe(dataframe, columns):
    return [
        tuple(clean_value(row[column]) for column in columns)
        for _, row in dataframe.iterrows()
    ]


def upsert_dim_brand(connection, dataframe):
    if dataframe.empty:
        return

    columns = ["brand_id", "brand_name"]
    rows = rows_from_dataframe(dataframe, columns)
    query = """
        INSERT INTO jumia_dw.dim_brand (brand_id, brand_name)
        VALUES %s
        ON CONFLICT (brand_id) DO UPDATE
        SET brand_name = EXCLUDED.brand_name;
    """
    with connection.cursor() as cursor:
        execute_values(cursor, query, rows)


def upsert_dim_price_category(connection, dataframe):
    if dataframe.empty:
        return

    columns = ["category_id", "category_name", "category_order"]
    rows = rows_from_dataframe(dataframe, columns)
    query = """
        INSERT INTO jumia_dw.dim_price_category (category_id, category_name, category_order)
        VALUES %s
        ON CONFLICT (category_id) DO UPDATE
        SET
            category_name = EXCLUDED.category_name,
            category_order = EXCLUDED.category_order;
    """
    with connection.cursor() as cursor:
        execute_values(cursor, query, rows)


def upsert_dim_date(connection, dataframe):
    if dataframe.empty:
        return

    dataframe = dataframe.rename(columns={"date": "full_date"})
    columns = ["date_id", "full_date", "year", "quarter", "month", "day", "day_name"]
    rows = rows_from_dataframe(dataframe, columns)
    query = """
        INSERT INTO jumia_dw.dim_date
            (date_id, full_date, year, quarter, month, day, day_name)
        VALUES %s
        ON CONFLICT (date_id) DO UPDATE
        SET
            full_date = EXCLUDED.full_date,
            year = EXCLUDED.year,
            quarter = EXCLUDED.quarter,
            month = EXCLUDED.month,
            day = EXCLUDED.day,
            day_name = EXCLUDED.day_name;
    """
    with connection.cursor() as cursor:
        execute_values(cursor, query, rows)


def upsert_fact_products(connection, dataframe):
    if dataframe.empty:
        return

    columns = [
        "product_id",
        "brand_id",
        "category_id",
        "date_id",
        "product_title",
        "product_url",
        "source",
        "currency",
        "price",
        "old_price",
        "is_promotion",
        "discount_amount",
        "discount_percentage",
        "rating",
    ]
    rows = rows_from_dataframe(dataframe, columns)
    query = """
        INSERT INTO jumia_dw.fact_products
            (
                product_id,
                brand_id,
                category_id,
                date_id,
                product_title,
                product_url,
                source,
                currency,
                price,
                old_price,
                is_promotion,
                discount_amount,
                discount_percentage,
                rating
            )
        VALUES %s
        ON CONFLICT (product_id) DO UPDATE
        SET
            brand_id = EXCLUDED.brand_id,
            category_id = EXCLUDED.category_id,
            date_id = EXCLUDED.date_id,
            product_title = EXCLUDED.product_title,
            product_url = EXCLUDED.product_url,
            source = EXCLUDED.source,
            currency = EXCLUDED.currency,
            price = EXCLUDED.price,
            old_price = EXCLUDED.old_price,
            is_promotion = EXCLUDED.is_promotion,
            discount_amount = EXCLUDED.discount_amount,
            discount_percentage = EXCLUDED.discount_percentage,
            rating = EXCLUDED.rating,
            loaded_at = CURRENT_TIMESTAMP;
    """
    with connection.cursor() as cursor:
        execute_values(cursor, query, rows)


def main():
    client = minio_client()
    local_files = download_gold_files(client)

    tables = {
        table_name: read_gold_csv(local_file)
        for table_name, local_file in local_files.items()
    }

    with connect_dw() as connection:
        create_tables(connection)
        upsert_dim_brand(connection, tables["dim_brand"])
        upsert_dim_price_category(connection, tables["dim_price_category"])
        upsert_dim_date(connection, tables["dim_date"])
        upsert_fact_products(connection, tables["fact_products"])
        connection.commit()

    print("Gold star schema loaded into PostgreSQL successfully")


if __name__ == "__main__":
    main()
