CREATE SCHEMA IF NOT EXISTS jumia_dw;

CREATE TABLE IF NOT EXISTS jumia_dw.dim_brand (
    brand_id INTEGER PRIMARY KEY,
    brand_name TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS jumia_dw.dim_price_category (
    category_id INTEGER PRIMARY KEY,
    category_name TEXT NOT NULL UNIQUE,
    category_order INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS jumia_dw.dim_date (
    date_id INTEGER PRIMARY KEY,
    full_date DATE NOT NULL UNIQUE,
    year INTEGER NOT NULL,
    quarter INTEGER NOT NULL,
    month INTEGER NOT NULL,
    day INTEGER NOT NULL,
    day_name TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS jumia_dw.fact_products (
    product_id TEXT PRIMARY KEY,
    brand_id INTEGER NOT NULL REFERENCES jumia_dw.dim_brand (brand_id),
    category_id INTEGER NOT NULL REFERENCES jumia_dw.dim_price_category (category_id),
    date_id INTEGER NOT NULL REFERENCES jumia_dw.dim_date (date_id),
    product_title TEXT NOT NULL,
    product_url TEXT,
    source TEXT NOT NULL,
    currency TEXT NOT NULL,
    price NUMERIC(12, 2) NOT NULL,
    old_price NUMERIC(12, 2),
    is_promotion BOOLEAN NOT NULL,
    discount_amount NUMERIC(12, 2) NOT NULL DEFAULT 0,
    discount_percentage NUMERIC(8, 2) NOT NULL DEFAULT 0,
    rating NUMERIC(4, 2),
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_fact_products_brand_id
    ON jumia_dw.fact_products (brand_id);

CREATE INDEX IF NOT EXISTS idx_fact_products_category_id
    ON jumia_dw.fact_products (category_id);

CREATE INDEX IF NOT EXISTS idx_fact_products_date_id
    ON jumia_dw.fact_products (date_id);
