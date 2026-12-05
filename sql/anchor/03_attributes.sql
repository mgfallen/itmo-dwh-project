-- Клиент: ФИО и паспорт
CREATE TABLE IF NOT EXISTS anchor_tours.attr_customer_full_name (
    hist_id BIGSERIAL PRIMARY KEY,
    customer_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_customer(customer_id),
    full_name TEXT NOT NULL,
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    loaddate DATE NOT NULL,
    CHECK (valid_from <= valid_to)
);
CREATE INDEX IF NOT EXISTS idx_attr_cust_name_lookup
    ON anchor_tours.attr_customer_full_name (customer_id, valid_from, valid_to);

CREATE TABLE IF NOT EXISTS anchor_tours.attr_customer_passport (
    hist_id BIGSERIAL PRIMARY KEY,
    customer_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_customer(customer_id),
    passport_num TEXT NOT NULL,
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    loaddate DATE NOT NULL,
    CHECK (valid_from <= valid_to)
);
CREATE INDEX IF NOT EXISTS idx_attr_cust_pass_lookup
    ON anchor_tours.attr_customer_passport (customer_id, valid_from, valid_to);

-- Тур: даты начала и окончания
CREATE TABLE IF NOT EXISTS anchor_tours.attr_tour_start_date (
    hist_id BIGSERIAL PRIMARY KEY,
    tour_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_tour(tour_id),
    start_date DATE NOT NULL,
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    loaddate DATE NOT NULL,
    CHECK (valid_from <= valid_to)
);
CREATE INDEX IF NOT EXISTS idx_attr_tour_start_lookup
    ON anchor_tours.attr_tour_start_date (tour_id, valid_from, valid_to);

CREATE TABLE IF NOT EXISTS anchor_tours.attr_tour_end_date (
    hist_id BIGSERIAL PRIMARY KEY,
    tour_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_tour(tour_id),
    end_date DATE NOT NULL,
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    loaddate DATE NOT NULL,
    CHECK (valid_from <= valid_to)
);
CREATE INDEX IF NOT EXISTS idx_attr_tour_end_lookup
    ON anchor_tours.attr_tour_end_date (tour_id, valid_from, valid_to);

-- Отель: название, адрес, звёздность, цена за ночь
CREATE TABLE IF NOT EXISTS anchor_tours.attr_hotel_name (
    hist_id BIGSERIAL PRIMARY KEY,
    hotel_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_hotel(hotel_id),
    hotel_name TEXT NOT NULL,
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    loaddate DATE NOT NULL,
    CHECK (valid_from <= valid_to)
);
CREATE INDEX IF NOT EXISTS idx_attr_hotel_name_lookup
    ON anchor_tours.attr_hotel_name (hotel_id, valid_from, valid_to);

CREATE TABLE IF NOT EXISTS anchor_tours.attr_hotel_address (
    hist_id BIGSERIAL PRIMARY KEY,
    hotel_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_hotel(hotel_id),
    address TEXT NOT NULL,
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    loaddate DATE NOT NULL,
    CHECK (valid_from <= valid_to)
);

CREATE TABLE IF NOT EXISTS anchor_tours.attr_hotel_stars (
    hist_id BIGSERIAL PRIMARY KEY,
    hotel_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_hotel(hotel_id),
    stars SMALLINT NOT NULL CHECK (stars BETWEEN 1 AND 5),
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    loaddate DATE NOT NULL,
    CHECK (valid_from <= valid_to)
);

CREATE TABLE IF NOT EXISTS anchor_tours.attr_hotel_price (
    hist_id BIGSERIAL PRIMARY KEY,
    hotel_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_hotel(hotel_id),
    price_per_night NUMERIC(12, 2) NOT NULL CHECK (price_per_night >= 0),
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    loaddate DATE NOT NULL,
    CHECK (valid_from <= valid_to)
);
CREATE INDEX IF NOT EXISTS idx_attr_hotel_price_lookup
    ON anchor_tours.attr_hotel_price (hotel_id, valid_from, valid_to);

-- Рейс / авиабилет: дата вылета, цена, класс, место, авиакомпания
CREATE TABLE IF NOT EXISTS anchor_tours.attr_flight_date (
    hist_id BIGSERIAL PRIMARY KEY,
    flight_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_flight(flight_id),
    flight_date DATE NOT NULL,
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    loaddate DATE NOT NULL,
    CHECK (valid_from <= valid_to)
);
CREATE INDEX IF NOT EXISTS idx_attr_flight_date_lookup
    ON anchor_tours.attr_flight_date (flight_id, valid_from, valid_to);

CREATE TABLE IF NOT EXISTS anchor_tours.attr_flight_price (
    hist_id BIGSERIAL PRIMARY KEY,
    flight_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_flight(flight_id),
    flight_price NUMERIC(12, 2) NOT NULL CHECK (flight_price >= 0),
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    loaddate DATE NOT NULL,
    CHECK (valid_from <= valid_to)
);
CREATE INDEX IF NOT EXISTS idx_attr_flight_price_lookup
    ON anchor_tours.attr_flight_price (flight_id, valid_from, valid_to);

CREATE TABLE IF NOT EXISTS anchor_tours.attr_flight_class (
    hist_id BIGSERIAL PRIMARY KEY,
    flight_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_flight(flight_id),
    flight_class_code TEXT NOT NULL REFERENCES anchor_tours.knot_flight_class(flight_class_code),
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    loaddate DATE NOT NULL,
    CHECK (valid_from <= valid_to)
);

CREATE TABLE IF NOT EXISTS anchor_tours.attr_flight_seat (
    hist_id BIGSERIAL PRIMARY KEY,
    flight_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_flight(flight_id),
    seat_no TEXT NOT NULL,
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    loaddate DATE NOT NULL,
    CHECK (valid_from <= valid_to)
);

CREATE TABLE IF NOT EXISTS anchor_tours.attr_flight_airline (
    hist_id BIGSERIAL PRIMARY KEY,
    flight_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_flight(flight_id),
    airline_code TEXT NOT NULL REFERENCES anchor_tours.knot_airline(airline_code),
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    loaddate DATE NOT NULL,
    CHECK (valid_from <= valid_to)
);

-- Виза: тип, дата выдачи, дата окончания срока действия, статус
CREATE TABLE IF NOT EXISTS anchor_tours.attr_visa_type (
    hist_id BIGSERIAL PRIMARY KEY,
    visa_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_visa(visa_id),
    visa_type_code TEXT NOT NULL REFERENCES anchor_tours.knot_visa_type(visa_type_code),
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    loaddate DATE NOT NULL,
    CHECK (valid_from <= valid_to)
);

CREATE TABLE IF NOT EXISTS anchor_tours.attr_visa_issue_date (
    hist_id BIGSERIAL PRIMARY KEY,
    visa_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_visa(visa_id),
    issue_date DATE NOT NULL,
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    loaddate DATE NOT NULL,
    CHECK (valid_from <= valid_to)
);

CREATE TABLE IF NOT EXISTS anchor_tours.attr_visa_expiry_date (
    hist_id BIGSERIAL PRIMARY KEY,
    visa_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_visa(visa_id),
    expiry_date DATE NOT NULL,
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    loaddate DATE NOT NULL,
    CHECK (valid_from <= valid_to)
);
CREATE INDEX IF NOT EXISTS idx_attr_visa_expiry_lookup
    ON anchor_tours.attr_visa_expiry_date (visa_id, valid_from, valid_to);

CREATE TABLE IF NOT EXISTS anchor_tours.attr_visa_status (
    hist_id BIGSERIAL PRIMARY KEY,
    visa_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_visa(visa_id),
    visa_status TEXT NOT NULL,
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    loaddate DATE NOT NULL,
    CHECK (valid_from <= valid_to)
);

-- Бронирование: статус и итоговая сумма
CREATE TABLE IF NOT EXISTS anchor_tours.attr_booking_status (
    hist_id BIGSERIAL PRIMARY KEY,
    booking_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_booking(booking_id),
    booking_status_code TEXT NOT NULL REFERENCES anchor_tours.knot_booking_status(booking_status_code),
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    loaddate DATE NOT NULL,
    CHECK (valid_from <= valid_to)
);

CREATE TABLE IF NOT EXISTS anchor_tours.attr_booking_total (
    hist_id BIGSERIAL PRIMARY KEY,
    booking_id BIGINT NOT NULL REFERENCES anchor_tours.anchor_booking(booking_id),
    booking_total NUMERIC(12, 2) NOT NULL CHECK (booking_total >= 0),
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    loaddate DATE NOT NULL,
    CHECK (valid_from <= valid_to)
);