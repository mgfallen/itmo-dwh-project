-- 1. Текущий профиль клиента на текущую дату (с числом завершённых туров)
CREATE OR REPLACE VIEW anchor_tours.v_customer_current_profile AS
WITH curr_name AS (
    SELECT DISTINCT ON (customer_id) customer_id, full_name
    FROM anchor_tours.attr_customer_full_name
    WHERE CURRENT_DATE BETWEEN valid_from AND valid_to
    ORDER BY customer_id, valid_from DESC, hist_id DESC
),
curr_pass AS (
    SELECT DISTINCT ON (customer_id) customer_id, passport_num
    FROM anchor_tours.attr_customer_passport
    WHERE CURRENT_DATE BETWEEN valid_from AND valid_to
    ORDER BY customer_id, valid_from DESC, hist_id DESC
),
completed_tours AS (
    SELECT
        tcb.customer_id,
        COUNT(DISTINCT ttb.tour_id) AS completed_tours_count
    FROM anchor_tours.tie_customer_booking tcb
    JOIN anchor_tours.tie_tour_booking ttb
      ON ttb.booking_id = tcb.booking_id
     AND CURRENT_DATE BETWEEN ttb.valid_from AND ttb.valid_to
    JOIN anchor_tours.attr_booking_status abs_cur
      ON abs_cur.booking_id = tcb.booking_id
     AND CURRENT_DATE BETWEEN abs_cur.valid_from AND abs_cur.valid_to
    WHERE CURRENT_DATE BETWEEN tcb.valid_from AND tcb.valid_to
      AND abs_cur.booking_status_code = 'COMPLETED'
    GROUP BY tcb.customer_id
)
SELECT
    ac.customer_id,
    ac.customer_bk,
    COALESCE(cn.full_name, 'Не указано') AS full_name,
    COALESCE(cp.passport_num, 'Не указан') AS passport_num,
    COALESCE(ct.completed_tours_count, 0) AS completed_tours_count
FROM anchor_tours.anchor_customer ac
LEFT JOIN curr_name cn ON cn.customer_id = ac.customer_id
LEFT JOIN curr_pass cp ON cp.customer_id = ac.customer_id
LEFT JOIN completed_tours ct ON ct.customer_id = ac.customer_id;


-- 2. Стоимость тура на момент бронирования (пересечение интервалов валидности и даты бронирования)
CREATE OR REPLACE VIEW anchor_tours.v_booking_cost_at_booking_date AS
SELECT
    ab.booking_id,
    ab.booking_bk,
    ac.customer_bk,
    atour.tour_bk,
    tcb.booking_created_date,
    COALESCE(ahp.price_per_night, 0) AS hotel_price_per_night_at_booking,
    COALESCE((tth.checkout_date - tth.checkin_date), 0) AS hotel_nights,
    COALESCE(ahp.price_per_night, 0) * COALESCE((tth.checkout_date - tth.checkin_date), 0) AS hotel_total_at_booking,
    COALESCE(afp.flight_price, 0) AS flight_price_at_booking,
    (
        COALESCE(ahp.price_per_night, 0) * COALESCE((tth.checkout_date - tth.checkin_date), 0)
        + COALESCE(afp.flight_price, 0)
    ) AS reconstructed_tour_cost_at_booking,
    abt.booking_total AS recorded_booking_total,
    kc.country_name AS destination_country,
    CASE
        WHEN EXTRACT(MONTH FROM tcb.booking_created_date) IN (12, 1, 2) THEN 'Winter'
        WHEN EXTRACT(MONTH FROM tcb.booking_created_date) IN (3, 4, 5) THEN 'Spring'
        WHEN EXTRACT(MONTH FROM tcb.booking_created_date) IN (6, 7, 8) THEN 'Summer'
        ELSE 'Autumn'
    END AS season_name
FROM anchor_tours.anchor_booking ab
JOIN anchor_tours.tie_customer_booking tcb
  ON tcb.booking_id = ab.booking_id
 AND tcb.booking_created_date BETWEEN tcb.valid_from AND tcb.valid_to
JOIN anchor_tours.anchor_customer ac
  ON ac.customer_id = tcb.customer_id
JOIN anchor_tours.tie_tour_booking ttb
  ON ttb.booking_id = ab.booking_id
 AND tcb.booking_created_date BETWEEN ttb.valid_from AND ttb.valid_to
JOIN anchor_tours.anchor_tour atour
  ON atour.tour_id = ttb.tour_id
LEFT JOIN anchor_tours.tie_tour_country ttc
  ON ttc.tour_id = atour.tour_id
 AND tcb.booking_created_date BETWEEN ttc.valid_from AND ttc.valid_to
LEFT JOIN anchor_tours.anchor_country acountry
  ON acountry.country_id = ttc.country_id
LEFT JOIN anchor_tours.knot_country kc
  ON kc.country_code = acountry.country_bk
LEFT JOIN anchor_tours.tie_tour_hotel tth
  ON tth.tour_id = atour.tour_id
 AND tcb.booking_created_date BETWEEN tth.valid_from AND tth.valid_to
LEFT JOIN anchor_tours.attr_hotel_price ahp
  ON ahp.hotel_id = tth.hotel_id
 AND tcb.booking_created_date BETWEEN ahp.valid_from AND ahp.valid_to
LEFT JOIN anchor_tours.tie_tour_flight ttf
  ON ttf.tour_id = atour.tour_id
 AND tcb.booking_created_date BETWEEN ttf.valid_from AND ttf.valid_to
LEFT JOIN anchor_tours.attr_flight_price afp
  ON afp.flight_id = ttf.flight_id
 AND tcb.booking_created_date BETWEEN afp.valid_from AND afp.valid_to
LEFT JOIN anchor_tours.attr_booking_total abt
  ON abt.booking_id = ab.booking_id
 AND tcb.booking_created_date BETWEEN abt.valid_from AND abt.valid_to;


-- 3. История изменения цены отеля с интервалами действия
CREATE OR REPLACE VIEW anchor_tours.v_hotel_price_history AS
SELECT
    ah.hotel_id,
    ah.hotel_bk,
    COALESCE(ahn.hotel_name, ah.hotel_bk) AS hotel_name,
    ahp.price_per_night,
    ahp.valid_from,
    ahp.valid_to,
    CASE WHEN ahp.valid_to = DATE '9999-12-31' THEN TRUE ELSE FALSE END AS is_current,
    ahp.loaddate
FROM anchor_tours.attr_hotel_price ahp
JOIN anchor_tours.anchor_hotel ah
  ON ah.hotel_id = ahp.hotel_id
LEFT JOIN anchor_tours.attr_hotel_name ahn
  ON ahn.hotel_id = ah.hotel_id
 AND ahp.valid_from BETWEEN ahn.valid_from AND ahn.valid_to
ORDER BY ah.hotel_bk, ahp.valid_from;


-- 4. Клиенты с просроченной визой на дату вылета
CREATE OR REPLACE VIEW anchor_tours.v_visa_expiry_issues AS
SELECT DISTINCT
    ac.customer_id,
    ac.customer_bk,
    cn.full_name,
    ab.booking_bk,
    atour.tour_bk,
    av.visa_bk,
    afd.flight_date,
    aved.expiry_date AS visa_expiry_date,
    (afd.flight_date - aved.expiry_date) AS days_expired_before_flight
FROM anchor_tours.tie_customer_booking tcb
JOIN anchor_tours.anchor_customer ac
  ON ac.customer_id = tcb.customer_id
LEFT JOIN anchor_tours.attr_customer_full_name cn
  ON cn.customer_id = ac.customer_id
 AND CURRENT_DATE BETWEEN cn.valid_from AND cn.valid_to
JOIN anchor_tours.anchor_booking ab
  ON ab.booking_id = tcb.booking_id
JOIN anchor_tours.tie_tour_booking ttb
  ON ttb.booking_id = ab.booking_id
JOIN anchor_tours.anchor_tour atour
  ON atour.tour_id = ttb.tour_id
JOIN anchor_tours.tie_tour_flight ttf
  ON ttf.tour_id = atour.tour_id
JOIN anchor_tours.attr_flight_date afd
  ON afd.flight_id = ttf.flight_id
JOIN anchor_tours.tie_tour_visa ttv
  ON ttv.tour_id = atour.tour_id
JOIN anchor_tours.anchor_visa av
  ON av.visa_id = ttv.visa_id
JOIN anchor_tours.attr_visa_expiry_date aved
  ON aved.visa_id = ttv.visa_id
WHERE aved.expiry_date < afd.flight_date;


-- 5. Загрузка отелей по месяцам (количество ночей по checkin/checkout из tie_tour_hotel)
CREATE OR REPLACE VIEW anchor_tours.v_hotel_occupancy_monthly AS
WITH expanded_nights AS (
    SELECT
        tth.hotel_id,
        ah.hotel_bk,
        COALESCE(ahn.hotel_name, ah.hotel_bk) AS hotel_name,
        DATE_TRUNC('month', gs.night_date)::date AS occupancy_month,
        (tth.checkout_date - tth.checkin_date) AS stay_nights
    FROM anchor_tours.tie_tour_hotel tth
    JOIN anchor_tours.anchor_hotel ah
      ON ah.hotel_id = tth.hotel_id
    LEFT JOIN anchor_tours.attr_hotel_name ahn
      ON ahn.hotel_id = ah.hotel_id
     AND tth.valid_from BETWEEN ahn.valid_from AND ahn.valid_to
    CROSS JOIN LATERAL generate_series(
        tth.checkin_date,
        tth.checkout_date - INTERVAL '1 day',
        INTERVAL '1 day'
    ) AS gs(night_date)
    WHERE tth.valid_to = DATE '9999-12-31'
)
SELECT
    hotel_id,
    hotel_bk,
    hotel_name,
    occupancy_month,
    COUNT(*)::int AS booked_nights,
    ROUND(AVG(stay_nights)::numeric, 2) AS avg_stay_nights
FROM expanded_nights
GROUP BY hotel_id, hotel_bk, hotel_name, occupancy_month;


-- 6. Динамика полной стоимости тура во времени (непрерывные интервалы через оконные функции)
CREATE OR REPLACE VIEW anchor_tours.v_tour_cost_dynamics AS
WITH change_points AS (
    SELECT
        tth.tour_id,
        tth.checkin_date,
        tth.checkout_date,
        ahp.valid_from AS eff_date
    FROM anchor_tours.tie_tour_hotel tth
    JOIN anchor_tours.attr_hotel_price ahp
      ON ahp.hotel_id = tth.hotel_id
    WHERE tth.valid_to = DATE '9999-12-31'

    UNION

    SELECT
        ttf.tour_id,
        tth.checkin_date,
        tth.checkout_date,
        afp.valid_from AS eff_date
    FROM anchor_tours.tie_tour_flight ttf
    JOIN anchor_tours.attr_flight_price afp
      ON afp.flight_id = ttf.flight_id
    JOIN anchor_tours.tie_tour_hotel tth
      ON tth.tour_id = ttf.tour_id
     AND tth.valid_to = DATE '9999-12-31'
    WHERE ttf.valid_to = DATE '9999-12-31'
),
distinct_points AS (
    SELECT DISTINCT
        tour_id,
        checkin_date,
        checkout_date,
        eff_date AS interval_start
    FROM change_points
),
intervals AS (
    SELECT
        dp.tour_id,
        dp.checkin_date,
        dp.checkout_date,
        dp.interval_start,
        COALESCE(
            LEAD(dp.interval_start) OVER (PARTITION BY dp.tour_id ORDER BY dp.interval_start) - INTERVAL '1 day',
            DATE '9999-12-31'
        )::date AS interval_end
    FROM distinct_points dp
)
SELECT
    atour.tour_bk,
    i.interval_start,
    i.interval_end,
    COALESCE(ahp.price_per_night, 0) * (i.checkout_date - i.checkin_date) AS hotel_cost,
    COALESCE(afp.flight_price, 0) AS flight_cost,
    (
        COALESCE(ahp.price_per_night, 0) * (i.checkout_date - i.checkin_date)
        + COALESCE(afp.flight_price, 0)
    ) AS total_tour_cost
FROM intervals i
JOIN anchor_tours.anchor_tour atour
  ON atour.tour_id = i.tour_id
LEFT JOIN anchor_tours.tie_tour_hotel tth
  ON tth.tour_id = i.tour_id
 AND i.interval_start BETWEEN tth.valid_from AND tth.valid_to
LEFT JOIN anchor_tours.attr_hotel_price ahp
  ON ahp.hotel_id = tth.hotel_id
 AND i.interval_start BETWEEN ahp.valid_from AND ahp.valid_to
LEFT JOIN anchor_tours.tie_tour_flight ttf
  ON ttf.tour_id = i.tour_id
 AND i.interval_start BETWEEN ttf.valid_from AND ttf.valid_to
LEFT JOIN anchor_tours.attr_flight_price afp
  ON afp.flight_id = ttf.flight_id
 AND i.interval_start BETWEEN afp.valid_from AND afp.valid_to
ORDER BY atour.tour_bk, i.interval_start;


-- Материализованное представление для дашбордов (Операционные метрики и сезонность)
CREATE MATERIALIZED VIEW IF NOT EXISTS anchor_tours.mv_daily_booking_stats AS
SELECT
    tcb.booking_created_date AS booking_date,
    DATE_TRUNC('quarter', tcb.booking_created_date)::date AS booking_quarter,
    kc.country_name AS destination_country,
    COUNT(DISTINCT ab.booking_id) AS bookings_count,
    ROUND(AVG(v.reconstructed_tour_cost_at_booking)::numeric, 2) AS avg_tour_cost_at_booking,
    SUM(v.reconstructed_tour_cost_at_booking) AS total_tour_revenue
FROM anchor_tours.anchor_booking ab
JOIN anchor_tours.tie_customer_booking tcb
  ON tcb.booking_id = ab.booking_id
 AND tcb.valid_to = DATE '9999-12-31'
LEFT JOIN anchor_tours.v_booking_cost_at_booking_date v
  ON v.booking_id = ab.booking_id
LEFT JOIN anchor_tours.tie_tour_booking ttb
  ON ttb.booking_id = ab.booking_id
 AND ttb.valid_to = DATE '9999-12-31'
LEFT JOIN anchor_tours.tie_tour_country ttc
  ON ttc.tour_id = ttb.tour_id
 AND ttc.valid_to = DATE '9999-12-31'
LEFT JOIN anchor_tours.anchor_country acountry
  ON acountry.country_id = ttc.country_id
LEFT JOIN anchor_tours.knot_country kc
  ON kc.country_code = acountry.country_bk
GROUP BY
    tcb.booking_created_date,
    DATE_TRUNC('quarter', tcb.booking_created_date)::date,
    kc.country_name;

CREATE UNIQUE INDEX IF NOT EXISTS uq_mv_daily_booking_stats
    ON anchor_tours.mv_daily_booking_stats (booking_date, booking_quarter, destination_country);