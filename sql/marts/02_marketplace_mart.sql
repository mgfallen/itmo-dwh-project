CREATE SCHEMA IF NOT EXISTS marts;

CREATE TABLE IF NOT EXISTS marts.craft_market_craftsmans (
    craftsman_id BIGINT PRIMARY KEY,
    craftsman_name TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS marts.craft_market_masters_products (
    product_id BIGINT PRIMARY KEY,
    craftsman_id BIGINT NOT NULL REFERENCES marts.craft_market_craftsmans(craftsman_id),
    product_name TEXT NOT NULL,
    category_name TEXT NOT NULL,
    price NUMERIC(12, 2) NOT NULL
);

CREATE TABLE IF NOT EXISTS marts.craft_market_customers (
    customer_id BIGINT PRIMARY KEY,
    full_name TEXT NOT NULL,
    address TEXT NOT NULL,
    birth_date DATE NOT NULL,
    email TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS marts.craft_market_orders (
    order_id BIGINT PRIMARY KEY,
    customer_id BIGINT NOT NULL REFERENCES marts.craft_market_customers(customer_id),
    product_id BIGINT NOT NULL REFERENCES marts.craft_market_masters_products(product_id),
    order_created_at TIMESTAMP NOT NULL,
    order_completed_at TIMESTAMP,
    status TEXT NOT NULL, -- 'created', 'in_progress', 'delivery', 'completed', 'cancelled'
    quantity INT NOT NULL CHECK (quantity > 0),
    order_amount NUMERIC(12, 2) NOT NULL CHECK (order_amount >= 0),
    is_paid BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS marts.customer_monthly_mart (
    mart_row_id BIGSERIAL PRIMARY KEY,
    customer_id BIGINT NOT NULL,
    full_name TEXT NOT NULL,
    address TEXT NOT NULL,
    birth_date DATE NOT NULL,
    email TEXT NOT NULL,
    total_spent NUMERIC(14, 2) NOT NULL DEFAULT 0,
    platform_commission_10pct NUMERIC(14, 2) NOT NULL DEFAULT 0,
    orders_count INT NOT NULL DEFAULT 0,
    avg_order_amount NUMERIC(14, 2) NOT NULL DEFAULT 0,
    median_days_to_complete NUMERIC(10, 2),
    top_category TEXT,
    top_craftsman_id BIGINT,
    created_orders_count INT NOT NULL DEFAULT 0,
    in_progress_orders_count INT NOT NULL DEFAULT 0,
    delivery_orders_count INT NOT NULL DEFAULT 0,
    completed_orders_count INT NOT NULL DEFAULT 0,
    unfinished_orders_count INT NOT NULL DEFAULT 0,
    report_year INT NOT NULL,
    report_month INT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (customer_id, report_year, report_month)
);

-- Запрос / пересчёт витрины (можно выполнять как SELECT или INSERT ... ON CONFLICT DO UPDATE)
WITH base_orders AS (
    SELECT
        o.order_id,
        o.customer_id,
        o.product_id,
        mp.craftsman_id,
        mp.category_name,
        o.order_created_at,
        o.order_completed_at,
        o.status,
        o.quantity,
        o.order_amount,
        o.is_paid,
        EXTRACT(YEAR FROM o.order_created_at)::int AS report_year,
        EXTRACT(MONTH FROM o.order_created_at)::int AS report_month,
        CASE
            WHEN o.status = 'completed' AND o.order_completed_at IS NOT NULL THEN
                EXTRACT(EPOCH FROM (o.order_completed_at - o.order_created_at)) / 86400.0
        END AS days_to_complete
    FROM marts.craft_market_orders o
    JOIN marts.craft_market_masters_products mp
      ON mp.product_id = o.product_id
),
order_aggs AS (
    SELECT
        customer_id,
        report_year,
        report_month,
        COALESCE(SUM(CASE WHEN is_paid THEN order_amount ELSE 0 END), 0)::numeric(14, 2) AS total_spent,
        ROUND(COALESCE(SUM(CASE WHEN is_paid THEN order_amount ELSE 0 END), 0) * 0.10, 2)::numeric(14, 2) AS platform_commission_10pct,
        COUNT(*)::int AS orders_count,
        ROUND(COALESCE(AVG(order_amount), 0), 2)::numeric(14, 2) AS avg_order_amount,
        ROUND(
            PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY days_to_complete)
            FILTER (WHERE days_to_complete IS NOT NULL)::numeric,
            2
        ) AS median_days_to_complete,
        COUNT(*) FILTER (WHERE status = 'created')::int AS created_orders_count,
        COUNT(*) FILTER (WHERE status = 'in_progress')::int AS in_progress_orders_count,
        COUNT(*) FILTER (WHERE status = 'delivery')::int AS delivery_orders_count,
        COUNT(*) FILTER (WHERE status = 'completed')::int AS completed_orders_count,
        COUNT(*) FILTER (WHERE status <> 'completed')::int AS unfinished_orders_count
    FROM base_orders
    GROUP BY customer_id, report_year, report_month
),
ranked_categories AS (
    SELECT
        customer_id,
        report_year,
        report_month,
        category_name,
        ROW_NUMBER() OVER (
            PARTITION BY customer_id, report_year, report_month
            ORDER BY COUNT(*) DESC, SUM(order_amount) DESC, category_name ASC
        ) AS rn
    FROM base_orders
    GROUP BY customer_id, report_year, report_month, category_name
),
ranked_craftsmen AS (
    SELECT
        customer_id,
        report_year,
        report_month,
        craftsman_id,
        ROW_NUMBER() OVER (
            PARTITION BY customer_id, report_year, report_month
            ORDER BY COUNT(*) DESC, SUM(order_amount) DESC, craftsman_id ASC
        ) AS rn
    FROM base_orders
    GROUP BY customer_id, report_year, report_month, craftsman_id
)
INSERT INTO marts.customer_monthly_mart (
    customer_id,
    full_name,
    address,
    birth_date,
    email,
    total_spent,
    platform_commission_10pct,
    orders_count,
    avg_order_amount,
    median_days_to_complete,
    top_category,
    top_craftsman_id,
    created_orders_count,
    in_progress_orders_count,
    delivery_orders_count,
    completed_orders_count,
    unfinished_orders_count,
    report_year,
    report_month,
    updated_at
)
SELECT
    oa.customer_id,
    c.full_name,
    c.address,
    c.birth_date,
    c.email,
    oa.total_spent,
    oa.platform_commission_10pct,
    oa.orders_count,
    oa.avg_order_amount,
    oa.median_days_to_complete,
    rc.category_name AS top_category,
    rcr.craftsman_id AS top_craftsman_id,
    oa.created_orders_count,
    oa.in_progress_orders_count,
    oa.delivery_orders_count,
    oa.completed_orders_count,
    oa.unfinished_orders_count,
    oa.report_year,
    oa.report_month,
    NOW()
FROM order_aggs oa
JOIN marts.craft_market_customers c
  ON c.customer_id = oa.customer_id
LEFT JOIN ranked_categories rc
  ON rc.customer_id = oa.customer_id
 AND rc.report_year = oa.report_year
 AND rc.report_month = oa.report_month
 AND rc.rn = 1
LEFT JOIN ranked_craftsmen rcr
  ON rcr.customer_id = oa.customer_id
 AND rcr.report_year = oa.report_year
 AND rcr.report_month = oa.report_month
 AND rcr.rn = 1
ON CONFLICT (customer_id, report_year, report_month) DO UPDATE SET
    full_name = EXCLUDED.full_name,
    address = EXCLUDED.address,
    birth_date = EXCLUDED.birth_date,
    email = EXCLUDED.email,
    total_spent = EXCLUDED.total_spent,
    platform_commission_10pct = EXCLUDED.platform_commission_10pct,
    orders_count = EXCLUDED.orders_count,
    avg_order_amount = EXCLUDED.avg_order_amount,
    median_days_to_complete = EXCLUDED.median_days_to_complete,
    top_category = EXCLUDED.top_category,
    top_craftsman_id = EXCLUDED.top_craftsman_id,
    created_orders_count = EXCLUDED.created_orders_count,
    in_progress_orders_count = EXCLUDED.in_progress_orders_count,
    delivery_orders_count = EXCLUDED.delivery_orders_count,
    completed_orders_count = EXCLUDED.completed_orders_count,
    unfinished_orders_count = EXCLUDED.unfinished_orders_count,
    report_year = EXCLUDED.report_year,
    report_month = EXCLUDED.report_month,
    updated_at = NOW();