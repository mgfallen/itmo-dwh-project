CREATE TABLE IF NOT EXISTS anchor_tours.anchor_customer (
    customer_id BIGSERIAL PRIMARY KEY,
    customer_bk TEXT NOT NULL UNIQUE,
    loaddate DATE NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS anchor_tours.anchor_tour (
    tour_id BIGSERIAL PRIMARY KEY,
    tour_bk TEXT NOT NULL UNIQUE,
    loaddate DATE NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS anchor_tours.anchor_hotel (
    hotel_id BIGSERIAL PRIMARY KEY,
    hotel_bk TEXT NOT NULL UNIQUE,
    loaddate DATE NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS anchor_tours.anchor_flight (
    flight_id BIGSERIAL PRIMARY KEY,
    flight_bk TEXT NOT NULL UNIQUE,
    loaddate DATE NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS anchor_tours.anchor_visa (
    visa_id BIGSERIAL PRIMARY KEY,
    visa_bk TEXT NOT NULL UNIQUE,
    loaddate DATE NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS anchor_tours.anchor_country (
    country_id BIGSERIAL PRIMARY KEY,
    country_bk TEXT NOT NULL UNIQUE,
    loaddate DATE NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS anchor_tours.anchor_booking (
    booking_id BIGSERIAL PRIMARY KEY,
    booking_bk TEXT NOT NULL UNIQUE,
    loaddate DATE NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);