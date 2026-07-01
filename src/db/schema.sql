CREATE TABLE IF NOT EXISTS dim_products (
    product_id     INTEGER PRIMARY KEY,
    title          TEXT NOT NULL,
    category       TEXT NOT NULL,
    catalog_price  NUMERIC(10, 2) NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_orders (
    order_id          TEXT PRIMARY KEY,
    customer_name     TEXT NOT NULL,
    customer_country  TEXT NOT NULL,
    product_id        INTEGER NOT NULL REFERENCES dim_products(product_id),
    category          TEXT NOT NULL,
    unit_price        NUMERIC(10, 2) NOT NULL,
    quantity          INTEGER NOT NULL,
    line_total        NUMERIC(12, 2) NOT NULL,
    order_ts          TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS agg_daily_sales (
    run_date       DATE NOT NULL,
    category       TEXT NOT NULL,
    total_revenue  NUMERIC(12, 2) NOT NULL,
    total_units    INTEGER NOT NULL,
    order_count    INTEGER NOT NULL,
    PRIMARY KEY (run_date, category)
);
