CREATE SCHEMA IF NOT EXISTS anchor_tours;

-- Узлы (Knots): статические справочники
CREATE TABLE IF NOT EXISTS anchor_tours.knot_country (
    country_code TEXT PRIMARY KEY,
    country_name TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS anchor_tours.knot_visa_type (
    visa_type_code TEXT PRIMARY KEY,
    visa_type_name TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS anchor_tours.knot_flight_class (
    flight_class_code TEXT PRIMARY KEY,
    flight_class_name TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS anchor_tours.knot_booking_status (
    booking_status_code TEXT PRIMARY KEY,
    booking_status_name TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS anchor_tours.knot_airline (
    airline_code TEXT PRIMARY KEY,
    airline_name TEXT NOT NULL
);

-- Базовые справочные значения (идемпотентно)
INSERT INTO anchor_tours.knot_country (country_code, country_name) VALUES
    ('TR', 'Турция'),
    ('EG', 'Египет'),
    ('TH', 'Таиланд'),
    ('IT', 'Италия'),
    ('JP', 'Япония'),
    ('AE', 'ОАЭ'),
    ('GR', 'Греция')
ON CONFLICT (country_code) DO UPDATE SET country_name = EXCLUDED.country_name;

INSERT INTO anchor_tours.knot_visa_type (visa_type_code, visa_type_name) VALUES
    ('TOURIST', 'Туристическая'),
    ('TRANSIT', 'Транзитная'),
    ('SCHENGEN', 'Шенгенская'),
    ('NONE', 'Безвизовый въезд')
ON CONFLICT (visa_type_code) DO UPDATE SET visa_type_name = EXCLUDED.visa_type_name;

INSERT INTO anchor_tours.knot_flight_class (flight_class_code, flight_class_name) VALUES
    ('ECO', 'Эконом'),
    ('PREM_ECO', 'Комфорт / Премиум-эконом'),
    ('BIZ', 'Бизнес')
ON CONFLICT (flight_class_code) DO UPDATE SET flight_class_name = EXCLUDED.flight_class_name;

INSERT INTO anchor_tours.knot_booking_status (booking_status_code, booking_status_name) VALUES
    ('NEW', 'Создано'),
    ('CONFIRMED', 'Подтверждено'),
    ('MODIFIED', 'Изменено'),
    ('COMPLETED', 'Завершено'),
    ('CANCELLED', 'Отменено')
ON CONFLICT (booking_status_code) DO UPDATE SET booking_status_name = EXCLUDED.booking_status_name;

INSERT INTO anchor_tours.knot_airline (airline_code, airline_name) VALUES
    ('TK', 'Turkish Airlines'),
    ('MS', 'EgyptAir'),
    ('SU', 'Аэрофлот'),
    ('EK', 'Emirates'),
    ('AZ', 'ITA Airways'),
    ('JL', 'Japan Airlines')
ON CONFLICT (airline_code) DO UPDATE SET airline_name = EXCLUDED.airline_name;