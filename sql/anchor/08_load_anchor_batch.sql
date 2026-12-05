CREATE OR REPLACE FUNCTION anchor_tours.fn_apply_scd2_attr(
    p_attr_table TEXT,
    p_anchor_id_col TEXT,
    p_value_col TEXT,
    p_value_cast TEXT,
    p_source_table TEXT,
    p_source_anchor_join_col TEXT,
    p_anchor_table TEXT,
    p_source_value_expr TEXT,
    p_loaddate DATE
)
RETURNS TABLE(inserted_cnt BIGINT, closed_cnt BIGINT)
LANGUAGE plpgsql
AS $$
DECLARE
    v_prev_day DATE := p_loaddate - INTERVAL '1 day';
    v_ins BIGINT := 0;
    v_cls BIGINT := 0;
BEGIN
    EXECUTE format(
        $sql$
        WITH src AS (
            SELECT DISTINCT ON (anc.%1$I)
                anc.%1$I AS anchor_id,
                (%2$s)::%3$s AS new_val
            FROM anchor_tours.%4$I stg
            JOIN anchor_tours.%5$I anc
              ON anc.%6$I = stg.%6$I
            WHERE stg.loaddate = $1
              AND (%2$s) IS NOT NULL
            ORDER BY anc.%1$I
        ),
        curr AS (
            SELECT DISTINCT ON (%1$I)
                hist_id,
                %1$I AS anchor_id,
                %7$I AS curr_val,
                valid_from
            FROM anchor_tours.%8$I
            WHERE valid_to = DATE '9999-12-31'
            ORDER BY %1$I, valid_from DESC, hist_id DESC
        ),
        closed AS (
            UPDATE anchor_tours.%8$I tgt
            SET valid_to = GREATEST($2::date, curr.valid_from)::date
            FROM src, curr
            WHERE tgt.hist_id = curr.hist_id
              AND curr.anchor_id = src.anchor_id
              AND curr.curr_val IS DISTINCT FROM src.new_val
              AND curr.valid_from < $1
            RETURNING tgt.hist_id
        )
        SELECT COUNT(*)::bigint FROM closed;
        $sql$,
        p_anchor_id_col,
        p_source_value_expr,
        p_value_cast,
        p_source_table,
        p_anchor_table,
        p_source_anchor_join_col,
        p_value_col,
        p_attr_table
    )
    INTO v_cls
    USING p_loaddate, v_prev_day;

    EXECUTE format(
        $sql$
        WITH src AS (
            SELECT DISTINCT ON (anc.%1$I)
                anc.%1$I AS anchor_id,
                (%2$s)::%3$s AS new_val
            FROM anchor_tours.%4$I stg
            JOIN anchor_tours.%5$I anc
              ON anc.%6$I = stg.%6$I
            WHERE stg.loaddate = $1
              AND (%2$s) IS NOT NULL
            ORDER BY anc.%1$I
        ),
        curr AS (
            SELECT DISTINCT ON (%1$I)
                %1$I AS anchor_id,
                %7$I AS curr_val,
                valid_from
            FROM anchor_tours.%8$I
            WHERE valid_to = DATE '9999-12-31'
            ORDER BY %1$I, valid_from DESC, hist_id DESC
        ),
        ins AS (
            INSERT INTO anchor_tours.%8$I (%1$I, %7$I, valid_from, valid_to, loaddate)
            SELECT
                src.anchor_id,
                src.new_val,
                $1,
                DATE '9999-12-31',
                $1
            FROM src
            LEFT JOIN curr
              ON curr.anchor_id = src.anchor_id
            WHERE curr.anchor_id IS NULL
               OR curr.curr_val IS DISTINCT FROM src.new_val
            RETURNING hist_id
        )
        SELECT COUNT(*)::bigint FROM ins;
        $sql$,
        p_anchor_id_col,
        p_source_value_expr,
        p_value_cast,
        p_source_table,
        p_anchor_table,
        p_source_anchor_join_col,
        p_value_col,
        p_attr_table
    )
    INTO v_ins
    USING p_loaddate;

    inserted_cnt := COALESCE(v_ins, 0);
    closed_cnt := COALESCE(v_cls, 0);
    RETURN NEXT;
END;
$$;

CREATE OR REPLACE FUNCTION anchor_tours.sp_load_anchor_batch(p_loaddate DATE)
RETURNS TABLE(rows_inserted BIGINT, rows_closed BIGINT)
LANGUAGE plpgsql
AS $$
DECLARE
    v_step_ins BIGINT := 0;
    v_step_cls BIGINT := 0;
    v_total_ins BIGINT := 0;
    v_total_cls BIGINT := 0;
BEGIN
    -- 1. Уникальный список стран из батча (для knot_country и anchor_country)
    CREATE TEMP TABLE tmp_batch_countries ON COMMIT DROP AS
    SELECT DISTINCT country_bk
    FROM (
        SELECT country_bk
        FROM anchor_tours.staging_tours
        WHERE loaddate = p_loaddate AND country_bk IS NOT NULL AND country_bk <> ''
        UNION
        SELECT country_bk
        FROM anchor_tours.staging_visas
        WHERE loaddate = p_loaddate AND country_bk IS NOT NULL AND country_bk <> ''
    ) c;

    INSERT INTO anchor_tours.knot_country (country_code, country_name)
    SELECT country_bk, country_bk FROM tmp_batch_countries
    ON CONFLICT (country_code) DO NOTHING;

    INSERT INTO anchor_tours.knot_airline (airline_code, airline_name)
    SELECT DISTINCT airline_code, airline_code
    FROM anchor_tours.staging_flights
    WHERE loaddate = p_loaddate AND airline_code IS NOT NULL AND airline_code <> ''
    ON CONFLICT (airline_code) DO NOTHING;

    INSERT INTO anchor_tours.knot_flight_class (flight_class_code, flight_class_name)
    SELECT DISTINCT flight_class_code, flight_class_code
    FROM anchor_tours.staging_flights
    WHERE loaddate = p_loaddate AND flight_class_code IS NOT NULL AND flight_class_code <> ''
    ON CONFLICT (flight_class_code) DO NOTHING;

    INSERT INTO anchor_tours.knot_booking_status (booking_status_code, booking_status_name)
    SELECT DISTINCT booking_status_code, booking_status_code
    FROM anchor_tours.staging_bookings
    WHERE loaddate = p_loaddate AND booking_status_code IS NOT NULL AND booking_status_code <> ''
    ON CONFLICT (booking_status_code) DO NOTHING;

    -- 2. Якоря (Anchors)
    INSERT INTO anchor_tours.anchor_customer (customer_bk, loaddate)
    SELECT DISTINCT customer_bk, p_loaddate
    FROM anchor_tours.staging_customers
    WHERE loaddate = p_loaddate AND customer_bk IS NOT NULL AND customer_bk <> ''
    ON CONFLICT (customer_bk) DO NOTHING;
    GET DIAGNOSTICS v_step_ins = ROW_COUNT;
    v_total_ins := v_total_ins + v_step_ins;

    INSERT INTO anchor_tours.anchor_hotel (hotel_bk, loaddate)
    SELECT DISTINCT hotel_bk, p_loaddate
    FROM anchor_tours.staging_hotels
    WHERE loaddate = p_loaddate AND hotel_bk IS NOT NULL AND hotel_bk <> ''
    ON CONFLICT (hotel_bk) DO NOTHING;
    GET DIAGNOSTICS v_step_ins = ROW_COUNT;
    v_total_ins := v_total_ins + v_step_ins;

    INSERT INTO anchor_tours.anchor_flight (flight_bk, loaddate)
    SELECT DISTINCT flight_bk, p_loaddate
    FROM anchor_tours.staging_flights
    WHERE loaddate = p_loaddate AND flight_bk IS NOT NULL AND flight_bk <> ''
    ON CONFLICT (flight_bk) DO NOTHING;
    GET DIAGNOSTICS v_step_ins = ROW_COUNT;
    v_total_ins := v_total_ins + v_step_ins;

    INSERT INTO anchor_tours.anchor_visa (visa_bk, loaddate)
    SELECT DISTINCT visa_bk, p_loaddate
    FROM anchor_tours.staging_visas
    WHERE loaddate = p_loaddate AND visa_bk IS NOT NULL AND visa_bk <> ''
    ON CONFLICT (visa_bk) DO NOTHING;
    GET DIAGNOSTICS v_step_ins = ROW_COUNT;
    v_total_ins := v_total_ins + v_step_ins;

    INSERT INTO anchor_tours.anchor_country (country_bk, loaddate)
    SELECT country_bk, p_loaddate
    FROM tmp_batch_countries
    ON CONFLICT (country_bk) DO NOTHING;
    GET DIAGNOSTICS v_step_ins = ROW_COUNT;
    v_total_ins := v_total_ins + v_step_ins;

    INSERT INTO anchor_tours.anchor_tour (tour_bk, loaddate)
    SELECT DISTINCT tour_bk, p_loaddate
    FROM anchor_tours.staging_tours
    WHERE loaddate = p_loaddate AND tour_bk IS NOT NULL AND tour_bk <> ''
    ON CONFLICT (tour_bk) DO NOTHING;
    GET DIAGNOSTICS v_step_ins = ROW_COUNT;
    v_total_ins := v_total_ins + v_step_ins;

    INSERT INTO anchor_tours.anchor_booking (booking_bk, loaddate)
    SELECT DISTINCT booking_bk, p_loaddate
    FROM anchor_tours.staging_bookings
    WHERE loaddate = p_loaddate AND booking_bk IS NOT NULL AND booking_bk <> ''
    ON CONFLICT (booking_bk) DO NOTHING;
    GET DIAGNOSTICS v_step_ins = ROW_COUNT;
    v_total_ins := v_total_ins + v_step_ins;

    -- 3. Атрибуты через единый SCD2-хелпер
    FOR v_step_ins, v_step_cls IN
        SELECT * FROM anchor_tours.fn_apply_scd2_attr('attr_customer_full_name', 'customer_id', 'full_name', 'text', 'staging_customers', 'customer_bk', 'anchor_customer', 'stg.full_name', p_loaddate)
        UNION ALL
        SELECT * FROM anchor_tours.fn_apply_scd2_attr('attr_customer_passport', 'customer_id', 'passport_num', 'text', 'staging_customers', 'customer_bk', 'anchor_customer', 'stg.passport_num', p_loaddate)
        UNION ALL
        SELECT * FROM anchor_tours.fn_apply_scd2_attr('attr_hotel_name', 'hotel_id', 'hotel_name', 'text', 'staging_hotels', 'hotel_bk', 'anchor_hotel', 'stg.hotel_name', p_loaddate)
        UNION ALL
        SELECT * FROM anchor_tours.fn_apply_scd2_attr('attr_hotel_address', 'hotel_id', 'address', 'text', 'staging_hotels', 'hotel_bk', 'anchor_hotel', 'stg.address', p_loaddate)
        UNION ALL
        SELECT * FROM anchor_tours.fn_apply_scd2_attr('attr_hotel_stars', 'hotel_id', 'stars', 'smallint', 'staging_hotels', 'hotel_bk', 'anchor_hotel', 'stg.stars', p_loaddate)
        UNION ALL
        SELECT * FROM anchor_tours.fn_apply_scd2_attr('attr_hotel_price', 'hotel_id', 'price_per_night', 'numeric(12,2)', 'staging_hotels', 'hotel_bk', 'anchor_hotel', 'stg.price_per_night', p_loaddate)
        UNION ALL
        SELECT * FROM anchor_tours.fn_apply_scd2_attr('attr_flight_date', 'flight_id', 'flight_date', 'date', 'staging_flights', 'flight_bk', 'anchor_flight', 'stg.flight_date', p_loaddate)
        UNION ALL
        SELECT * FROM anchor_tours.fn_apply_scd2_attr('attr_flight_price', 'flight_id', 'flight_price', 'numeric(12,2)', 'staging_flights', 'flight_bk', 'anchor_flight', 'stg.flight_price', p_loaddate)
        UNION ALL
        SELECT * FROM anchor_tours.fn_apply_scd2_attr('attr_flight_class', 'flight_id', 'flight_class_code', 'text', 'staging_flights', 'flight_bk', 'anchor_flight', 'stg.flight_class_code', p_loaddate)
        UNION ALL
        SELECT * FROM anchor_tours.fn_apply_scd2_attr('attr_flight_seat', 'flight_id', 'seat_no', 'text', 'staging_flights', 'flight_bk', 'anchor_flight', 'stg.seat_no', p_loaddate)
        UNION ALL
        SELECT * FROM anchor_tours.fn_apply_scd2_attr('attr_flight_airline', 'flight_id', 'airline_code', 'text', 'staging_flights', 'flight_bk', 'anchor_flight', 'stg.airline_code', p_loaddate)
        UNION ALL
        SELECT * FROM anchor_tours.fn_apply_scd2_attr('attr_visa_type', 'visa_id', 'visa_type_code', 'text', 'staging_visas', 'visa_bk', 'anchor_visa', 'stg.visa_type_code', p_loaddate)
        UNION ALL
        SELECT * FROM anchor_tours.fn_apply_scd2_attr('attr_visa_issue_date', 'visa_id', 'issue_date', 'date', 'staging_visas', 'visa_bk', 'anchor_visa', 'stg.issue_date', p_loaddate)
        UNION ALL
        SELECT * FROM anchor_tours.fn_apply_scd2_attr('attr_visa_expiry_date', 'visa_id', 'expiry_date', 'date', 'staging_visas', 'visa_bk', 'anchor_visa', 'stg.expiry_date', p_loaddate)
        UNION ALL
        SELECT * FROM anchor_tours.fn_apply_scd2_attr('attr_visa_status', 'visa_id', 'visa_status', 'text', 'staging_visas', 'visa_bk', 'anchor_visa', 'stg.visa_status', p_loaddate)
        UNION ALL
        SELECT * FROM anchor_tours.fn_apply_scd2_attr('attr_tour_start_date', 'tour_id', 'start_date', 'date', 'staging_tours', 'tour_bk', 'anchor_tour', 'stg.tour_start_date', p_loaddate)
        UNION ALL
        SELECT * FROM anchor_tours.fn_apply_scd2_attr('attr_tour_end_date', 'tour_id', 'end_date', 'date', 'staging_tours', 'tour_bk', 'anchor_tour', 'stg.tour_end_date', p_loaddate)
        UNION ALL
        SELECT * FROM anchor_tours.fn_apply_scd2_attr('attr_booking_status', 'booking_id', 'booking_status_code', 'text', 'staging_bookings', 'booking_bk', 'anchor_booking', 'stg.booking_status_code', p_loaddate)
        UNION ALL
        SELECT * FROM anchor_tours.fn_apply_scd2_attr('attr_booking_total', 'booking_id', 'booking_total', 'numeric(12,2)', 'staging_bookings', 'booking_bk', 'anchor_booking', 'stg.booking_total', p_loaddate)
    LOOP
        v_total_ins := v_total_ins + COALESCE(v_step_ins, 0);
        v_total_cls := v_total_cls + COALESCE(v_step_cls, 0);
    END LOOP;

    -- 4. Связи (Ties) с дедупликацией активных версий
    INSERT INTO anchor_tours.tie_tour_country (tour_id, country_id, valid_from, valid_to, loaddate)
    SELECT DISTINCT atour.tour_id, ac.country_id, p_loaddate, DATE '9999-12-31', p_loaddate
    FROM anchor_tours.staging_tours st
    JOIN anchor_tours.anchor_tour atour ON atour.tour_bk = st.tour_bk
    JOIN anchor_tours.anchor_country ac ON ac.country_bk = st.country_bk
    WHERE st.loaddate = p_loaddate
      AND NOT EXISTS (
          SELECT 1 FROM anchor_tours.tie_tour_country t
          WHERE t.tour_id = atour.tour_id AND t.country_id = ac.country_id AND t.valid_to = DATE '9999-12-31'
      );
    GET DIAGNOSTICS v_step_ins = ROW_COUNT;
    v_total_ins := v_total_ins + v_step_ins;

    WITH closed_hotel AS (
        UPDATE anchor_tours.tie_tour_hotel tgt
        SET valid_to = GREATEST((p_loaddate - INTERVAL '1 day')::date, tgt.valid_from)
        FROM anchor_tours.staging_tours st
        JOIN anchor_tours.anchor_tour atour ON atour.tour_bk = st.tour_bk
        JOIN anchor_tours.anchor_hotel ah ON ah.hotel_bk = st.hotel_bk
        WHERE st.loaddate = p_loaddate
          AND st.checkin_date < st.checkout_date
          AND tgt.tour_id = atour.tour_id
          AND tgt.valid_to = DATE '9999-12-31'
          AND tgt.valid_from < p_loaddate
          AND (
              tgt.hotel_id IS DISTINCT FROM ah.hotel_id
              OR tgt.checkin_date IS DISTINCT FROM st.checkin_date
              OR tgt.checkout_date IS DISTINCT FROM st.checkout_date
          )
        RETURNING tgt.hist_id
    )
    SELECT COUNT(*)::bigint INTO v_step_cls FROM closed_hotel;
    v_total_cls := v_total_cls + COALESCE(v_step_cls, 0);

    INSERT INTO anchor_tours.tie_tour_hotel (tour_id, hotel_id, checkin_date, checkout_date, valid_from, valid_to, loaddate)
    SELECT DISTINCT atour.tour_id, ah.hotel_id, st.checkin_date, st.checkout_date, p_loaddate, DATE '9999-12-31', p_loaddate
    FROM anchor_tours.staging_tours st
    JOIN anchor_tours.anchor_tour atour ON atour.tour_bk = st.tour_bk
    JOIN anchor_tours.anchor_hotel ah ON ah.hotel_bk = st.hotel_bk
    WHERE st.loaddate = p_loaddate AND st.checkin_date < st.checkout_date
      AND NOT EXISTS (
          SELECT 1 FROM anchor_tours.tie_tour_hotel t
          WHERE t.tour_id = atour.tour_id AND t.hotel_id = ah.hotel_id
            AND t.checkin_date = st.checkin_date AND t.checkout_date = st.checkout_date
            AND t.valid_to = DATE '9999-12-31'
      );
    GET DIAGNOSTICS v_step_ins = ROW_COUNT;
    v_total_ins := v_total_ins + v_step_ins;

    INSERT INTO anchor_tours.tie_tour_flight (tour_id, flight_id, valid_from, valid_to, loaddate)
    SELECT DISTINCT atour.tour_id, af.flight_id, p_loaddate, DATE '9999-12-31', p_loaddate
    FROM anchor_tours.staging_tours st
    JOIN anchor_tours.anchor_tour atour ON atour.tour_bk = st.tour_bk
    JOIN anchor_tours.anchor_flight af ON af.flight_bk = st.flight_bk
    WHERE st.loaddate = p_loaddate
      AND NOT EXISTS (
          SELECT 1 FROM anchor_tours.tie_tour_flight t
          WHERE t.tour_id = atour.tour_id AND t.flight_id = af.flight_id AND t.valid_to = DATE '9999-12-31'
      );
    GET DIAGNOSTICS v_step_ins = ROW_COUNT;
    v_total_ins := v_total_ins + v_step_ins;

    INSERT INTO anchor_tours.tie_tour_visa (tour_id, visa_id, valid_from, valid_to, loaddate)
    SELECT DISTINCT atour.tour_id, av.visa_id, p_loaddate, DATE '9999-12-31', p_loaddate
    FROM anchor_tours.staging_tours st
    JOIN anchor_tours.anchor_tour atour ON atour.tour_bk = st.tour_bk
    JOIN anchor_tours.anchor_visa av ON av.visa_bk = st.visa_bk
    WHERE st.loaddate = p_loaddate AND st.visa_bk IS NOT NULL AND st.visa_bk <> ''
      AND NOT EXISTS (
          SELECT 1 FROM anchor_tours.tie_tour_visa t
          WHERE t.tour_id = atour.tour_id AND t.visa_id = av.visa_id AND t.valid_to = DATE '9999-12-31'
      );
    GET DIAGNOSTICS v_step_ins = ROW_COUNT;
    v_total_ins := v_total_ins + v_step_ins;

    INSERT INTO anchor_tours.tie_customer_booking (customer_id, booking_id, booking_created_date, valid_from, valid_to, loaddate)
    SELECT DISTINCT ac.customer_id, ab.booking_id, sb.booking_created_date, p_loaddate, DATE '9999-12-31', p_loaddate
    FROM anchor_tours.staging_bookings sb
    JOIN anchor_tours.anchor_customer ac ON ac.customer_bk = sb.customer_bk
    JOIN anchor_tours.anchor_booking ab ON ab.booking_bk = sb.booking_bk
    WHERE sb.loaddate = p_loaddate
      AND NOT EXISTS (
          SELECT 1 FROM anchor_tours.tie_customer_booking t
          WHERE t.customer_id = ac.customer_id AND t.booking_id = ab.booking_id AND t.valid_to = DATE '9999-12-31'
      );
    GET DIAGNOSTICS v_step_ins = ROW_COUNT;
    v_total_ins := v_total_ins + v_step_ins;

    INSERT INTO anchor_tours.tie_tour_booking (tour_id, booking_id, valid_from, valid_to, loaddate)
    SELECT DISTINCT atour.tour_id, ab.booking_id, p_loaddate, DATE '9999-12-31', p_loaddate
    FROM anchor_tours.staging_bookings sb
    JOIN anchor_tours.anchor_tour atour ON atour.tour_bk = sb.tour_bk
    JOIN anchor_tours.anchor_booking ab ON ab.booking_bk = sb.booking_bk
    WHERE sb.loaddate = p_loaddate
      AND NOT EXISTS (
          SELECT 1 FROM anchor_tours.tie_tour_booking t
          WHERE t.tour_id = atour.tour_id AND t.booking_id = ab.booking_id AND t.valid_to = DATE '9999-12-31'
      );
    GET DIAGNOSTICS v_step_ins = ROW_COUNT;
    v_total_ins := v_total_ins + v_step_ins;

    REFRESH MATERIALIZED VIEW anchor_tours.mv_daily_booking_stats;

    rows_inserted := v_total_ins;
    rows_closed := v_total_cls;
    RETURN NEXT;
END;
$$;
