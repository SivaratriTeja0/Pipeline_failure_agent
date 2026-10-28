-- Throwaway "warehouse" for the realistic ETL live test. Runs once when the container is created.
-- Every value is invented test data; emails use the reserved example.invalid domain.

CREATE SCHEMA staging;
CREATE SCHEMA analytics;

-- Source: one day of orders (the @once runs process 2026-01-01).
CREATE TABLE staging.orders_raw (
    order_id    integer PRIMARY KEY,
    order_date  date           NOT NULL,
    customer_id integer        NOT NULL,
    amount_usd  numeric(10, 2) NOT NULL
);
INSERT INTO staging.orders_raw (order_id, order_date, customer_id, amount_usd)
SELECT n, DATE '2026-01-01', 1 + (n % 40), round((10 + (n * 7.31) % 190)::numeric, 2)
FROM generate_series(1, 250) AS n;

-- Target: one row per day, upserted by sale_date (re-running a day gives the same final row).
CREATE TABLE analytics.daily_sales (
    sale_date   date PRIMARY KEY,
    orders      integer        NOT NULL,
    revenue_usd numeric(12, 2) NOT NULL,
    loaded_at   timestamptz    NOT NULL DEFAULT now()
);

-- Source for the customer dimension. The upstream team renamed email -> email_address last night,
-- so customer_dim_refresh (which still selects "email") fails with a real UndefinedColumn error.
CREATE TABLE staging.customers_raw (
    customer_id   integer PRIMARY KEY,
    full_name     text NOT NULL,
    email_address text NOT NULL,
    country       text NOT NULL
);
INSERT INTO staging.customers_raw (customer_id, full_name, email_address, country)
SELECT n, 'Test Customer ' || n, 'customer' || n || '@example.invalid',
       (ARRAY['DE', 'IN', 'US', 'GB'])[1 + n % 4]
FROM generate_series(1, 40) AS n;

CREATE TABLE analytics.dim_customer (
    customer_id integer PRIMARY KEY,
    full_name   text NOT NULL,
    email       text NOT NULL,
    country     text NOT NULL
);

-- Target for the nightly inventory snapshot (never written in this test: the task is killed first).
CREATE TABLE analytics.inventory_snapshot (
    snapshot_date date    NOT NULL,
    sku           text    NOT NULL,
    on_hand       integer NOT NULL,
    PRIMARY KEY (snapshot_date, sku)
);
