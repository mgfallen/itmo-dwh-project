CREATE TABLE IF NOT EXISTS anchor_tours.staging_hotels (
    loaddate DATE NOT NULL,
    hotel_bk TEXT NOT NULL,
    hotel_name TEXT NOT NULL,
    address TEXT NOT NULL,
    stars SMALLINT NOT NULL,
    price_per_night NUMERIC(12, 2) NOT NULL,
    PRIMARY KEY (loaddate, hotel_bk)
);

CREATE TABLE IF NOT EXISTS anchor_tours.staging_flights (
    loaddate DATE NOT NULL,
    flight_bk TEXT NOT NULL,
    airline_code TEXT NOT NULL,
    flight_date DATE NOT NULL,
    flight_class_code TEXT NOT NULL,
    seat_no TEXT NOT NULL,
    flight_price NUMERIC(12, 2) NOT NULL,
    PRIMARY KEY (loaddate, flight_bk)
);

CREATE TABLE IF NOT EXISTS anchor_tours.staging_visas (
    loaddate DATE NOT NULL,
    visa_bk TEXT NOT NULL,
    country_bk TEXT NOT NULL,
    visa_type_code TEXT NOT NULL,
    issue_date DATE NOT NULL,
    expiry_date DATE NOT NULL,
    visa_status TEXT NOT NULL,
    PRIMARY KEY (loaddate, visa_bk)
);

CREATE TABLE IF NOT EXISTS anchor_tours.staging_customers (
    loaddate DATE NOT NULL,
    customer_bk TEXT NOT NULL,
    full_name TEXT NOT NULL,
    passport_num TEXT NOT NULL,
    PRIMARY KEY (loaddate, customer_bk)
);

CREATE TABLE IF NOT EXISTS anchor_tours.staging_tours (
    loaddate DATE NOT NULL,
    tour_bk TEXT NOT NULL,
    country_bk TEXT NOT NULL,
    hotel_bk TEXT NOT NULL,
    flight_bk TEXT NOT NULL,
    visa_bk TEXT NOT NULL,
    tour_start_date DATE NOT NULL,
    tour_end_date DATE NOT NULL,
    checkin_date DATE NOT NULL,
    checkout_date DATE NOT NULL,
    PRIMARY KEY (loaddate, tour_bk)
);

CREATE TABLE IF NOT EXISTS anchor_tours.staging_bookings (
    loaddate DATE NOT NULL,
    booking_bk TEXT NOT NULL,
    customer_bk TEXT NOT NULL,
    tour_bk TEXT NOT NULL,
    booking_created_date DATE NOT NULL,
    booking_status_code TEXT NOT NULL,
    booking_total NUMERIC(12, 2) NOT NULL,
    PRIMARY KEY (loaddate, booking_bk)
);