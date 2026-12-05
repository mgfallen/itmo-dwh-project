CREATE SCHEMA IF NOT EXISTS external_source;

CREATE TABLE IF NOT EXISTS external_source.user_order_log (
    date_time TIMESTAMP NOT NULL,
    customer_id BIGINT NOT NULL,
    quantity INT NOT NULL CHECK (quantity > 0),
    payment_amount NUMERIC(12, 2) NOT NULL CHECK (payment_amount >= 0),
    loaddate DATE NOT NULL DEFAULT CURRENT_DATE
);

CREATE TABLE IF NOT EXISTS external_source.user_activity_log (
    date_time TIMESTAMP NOT NULL,
    customer_id BIGINT NOT NULL,
    loaddate DATE NOT NULL DEFAULT CURRENT_DATE
);

CREATE TABLE IF NOT EXISTS external_source.customer_research (
    date_id DATE NOT NULL,
    geo_id BIGINT NOT NULL,
    sales_qty INT NOT NULL CHECK (sales_qty >= 0),
    sales_amt NUMERIC(12, 2) NOT NULL CHECK (sales_amt >= 0),
    loaddate DATE NOT NULL DEFAULT CURRENT_DATE
);
