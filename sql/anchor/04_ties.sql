CREATE TABLE IF NOT EXISTS anchor_tours.tie_tour_country (
    hist_id BIGSERIAL PRIMARY KEY,
    tour_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_tour(tour_id),
    country_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_country(country_id),
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    loaddate DATE NOT NULL,
    CHECK (valid_from <= valid_to)
);

CREATE TABLE IF NOT EXISTS anchor_tours.tie_tour_hotel (
    hist_id BIGSERIAL PRIMARY KEY,
    tour_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_tour(tour_id),
    hotel_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_hotel(hotel_id),
    checkin_date DATE NOT NULL,
    checkout_date DATE NOT NULL,
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    loaddate DATE NOT NULL,
    CHECK (checkin_date < checkout_date),
    CHECK (valid_from <= valid_to)
);
CREATE INDEX IF NOT EXISTS idx_tie_tour_hotel_lookup
    ON anchor_tours.tie_tour_hotel (tour_id, hotel_id, valid_from, valid_to);

CREATE TABLE IF NOT EXISTS anchor_tours.tie_tour_flight (
    hist_id BIGSERIAL PRIMARY KEY,
    tour_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_tour(tour_id),
    flight_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_flight(flight_id),
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    loaddate DATE NOT NULL,
    CHECK (valid_from <= valid_to)
);
CREATE INDEX IF NOT EXISTS idx_tie_tour_flight_lookup
    ON anchor_tours.tie_tour_flight (tour_id, flight_id, valid_from, valid_to);

CREATE TABLE IF NOT EXISTS anchor_tours.tie_tour_visa (
    hist_id BIGSERIAL PRIMARY KEY,
    tour_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_tour(tour_id),
    visa_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_visa(visa_id),
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    loaddate DATE NOT NULL,
    CHECK (valid_from <= valid_to)
);
CREATE INDEX IF NOT EXISTS idx_tie_tour_visa_lookup
    ON anchor_tours.tie_tour_visa (tour_id, visa_id, valid_from, valid_to);

CREATE TABLE IF NOT EXISTS anchor_tours.tie_customer_booking (
    hist_id BIGSERIAL PRIMARY KEY,
    customer_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_customer(customer_id),
    booking_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_booking(booking_id),
    booking_created_date DATE NOT NULL,
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    loaddate DATE NOT NULL,
    CHECK (valid_from <= valid_to)
);
CREATE INDEX IF NOT EXISTS idx_tie_cust_booking_lookup
    ON anchor_tours.tie_customer_booking (customer_id, booking_id, valid_from, valid_to);

CREATE TABLE IF NOT EXISTS anchor_tours.tie_tour_booking (
    hist_id BIGSERIAL PRIMARY KEY,
    tour_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_tour(tour_id),
    booking_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_booking(booking_id),
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    loaddate DATE NOT NULL,
    CHECK (valid_from <= valid_to)
);
CREATE INDEX IF NOT EXISTS idx_tie_tour_booking_lookup
    ON anchor_tours.tie_tour_booking (tour_id, booking_id, valid_from, valid_to);