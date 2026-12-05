-- Дашборд 1: Операционные метрики
-- 1.1 Новые бронирования по дням (линейный график)
CREATE OR REPLACE VIEW anchor_tours.v_dash1_bookings_by_day AS
SELECT
    booking_date,
    SUM(bookings_count)::int AS bookings_count,
    SUM(total_tour_revenue)::numeric(14,2) AS daily_revenue
FROM anchor_tours.mv_daily_booking_stats
GROUP BY booking_date
ORDER BY booking_date;

-- 1.2 Средняя стоимость тура на момент бронирования (KPI-карточка)
CREATE OR REPLACE VIEW anchor_tours.v_dash1_kpi_avg_tour_cost AS
SELECT
    ROUND(AVG(reconstructed_tour_cost_at_booking)::numeric, 2) AS avg_tour_cost_at_booking,
    ROUND(AVG(recorded_booking_total)::numeric, 2) AS avg_recorded_booking_total,
    COUNT(*)::int AS bookings_evaluated
FROM anchor_tours.v_booking_cost_at_booking_date;

-- 1.3 Топ-5 направлений (столбчатая диаграмма)
CREATE OR REPLACE VIEW anchor_tours.v_dash1_top_destinations AS
SELECT
    COALESCE(destination_country, 'Не указано') AS destination_country,
    SUM(bookings_count)::int AS bookings_count,
    SUM(total_tour_revenue)::numeric(14,2) AS total_revenue
FROM anchor_tours.mv_daily_booking_stats
GROUP BY COALESCE(destination_country, 'Не указано')
ORDER BY bookings_count DESC, total_revenue DESC
LIMIT 5;

-- Дашборд 2: Загрузка отелей
-- 2.1 Загрузка по месяцам (heatmap: отель x месяц -> забронированные ночи)
CREATE OR REPLACE VIEW anchor_tours.v_dash2_hotel_heatmap AS
SELECT
    hotel_bk,
    hotel_name,
    occupancy_month,
    TO_CHAR(occupancy_month, 'YYYY-MM') AS year_month,
    booked_nights
FROM anchor_tours.v_hotel_occupancy_monthly
ORDER BY occupancy_month, hotel_bk;

-- 2.2 Средняя длительность проживания (бар по отелям)
CREATE OR REPLACE VIEW anchor_tours.v_dash2_avg_stay_by_hotel AS
SELECT
    hotel_bk,
    hotel_name,
    SUM(booked_nights)::int AS total_booked_nights,
    ROUND(AVG(avg_stay_nights)::numeric, 2) AS avg_stay_nights
FROM anchor_tours.v_hotel_occupancy_monthly
GROUP BY hotel_bk, hotel_name
ORDER BY avg_stay_nights DESC, total_booked_nights DESC;

-- Дашборд 3: Проблемы с визами
-- 3.1 Клиенты с истекшими визами на ближайшие вылеты (таблица)
CREATE OR REPLACE VIEW anchor_tours.v_dash3_visa_issues_upcoming AS
SELECT
    customer_bk,
    COALESCE(full_name, 'Не указано') AS full_name,
    booking_bk,
    tour_bk,
    visa_bk,
    flight_date,
    visa_expiry_date,
    days_expired_before_flight
FROM anchor_tours.v_visa_expiry_issues
WHERE flight_date >= CURRENT_DATE
ORDER BY flight_date ASC, days_expired_before_flight DESC;

-- 3.2 Доля туров с проблемами по визам (воронка / пирог)
CREATE OR REPLACE VIEW anchor_tours.v_dash3_visa_issue_share AS
WITH all_tours AS (
    SELECT COUNT(DISTINCT tour_id)::numeric AS total_cnt
    FROM anchor_tours.anchor_tour
),
bad_tours AS (
    SELECT COUNT(DISTINCT atour.tour_id)::numeric AS issue_cnt
    FROM anchor_tours.v_visa_expiry_issues v
    JOIN anchor_tours.anchor_tour atour ON atour.tour_bk = v.tour_bk
)
SELECT
    b.issue_cnt::int AS tours_with_visa_issues,
    GREATEST(a.total_cnt - b.issue_cnt, 0)::int AS tours_without_visa_issues,
    a.total_cnt::int AS total_tours,
    CASE
        WHEN a.total_cnt > 0 THEN ROUND((b.issue_cnt / a.total_cnt) * 100.0, 2)
        ELSE 0::numeric
    END AS issue_share_pct
FROM bad_tours b
CROSS JOIN all_tours a;

-- Дашборд 4: Исторические тренды
-- 4.1 Динамика средней цены на авиабилеты по месяцам (линия)
CREATE OR REPLACE VIEW anchor_tours.v_dash4_flight_price_monthly AS
WITH monthly AS (
    SELECT
        DATE_TRUNC('month', afd.flight_date)::date AS flight_month,
        ROUND(AVG(afp.flight_price)::numeric, 2) AS avg_flight_price,
        COUNT(*)::int AS flights_count
    FROM anchor_tours.attr_flight_price afp
    JOIN anchor_tours.anchor_flight af ON af.flight_id = afp.flight_id
    LEFT JOIN anchor_tours.attr_flight_date afd
      ON afd.flight_id = af.flight_id
     AND afp.valid_from BETWEEN afd.valid_from AND afd.valid_to
    WHERE afd.flight_date IS NOT NULL
    GROUP BY DATE_TRUNC('month', afd.flight_date)::date
)
SELECT
    flight_month,
    TO_CHAR(flight_month, 'YYYY-MM') AS year_month,
    avg_flight_price,
    flights_count
FROM monthly
ORDER BY flight_month;

-- 4.2 Сезонность стоимости туров по кварталам (столбцы по кварталам)
CREATE OR REPLACE VIEW anchor_tours.v_dash4_tour_seasonality_quarterly AS
SELECT
    booking_quarter,
    EXTRACT(YEAR FROM booking_quarter)::int AS year_num,
    'Q' || EXTRACT(QUARTER FROM booking_quarter)::int AS quarter_label,
    SUM(bookings_count)::int AS bookings_count,
    ROUND(AVG(avg_tour_cost_at_booking)::numeric, 2) AS avg_tour_cost,
    SUM(total_tour_revenue)::numeric(14,2) AS total_revenue
FROM anchor_tours.mv_daily_booking_stats
GROUP BY booking_quarter
ORDER BY booking_quarter;
