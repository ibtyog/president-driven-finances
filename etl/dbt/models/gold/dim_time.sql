WITH slots AS (
    SELECT slot_start_utc
    FROM generate_series(
        TIMESTAMPTZ '2025-01-18 00:00:00+00',
        TIMESTAMPTZ '2027-12-31 23:30:00+00',
        INTERVAL 30 MINUTE
    ) AS g(slot_start_utc)
),
local_time AS (
    SELECT
        slot_start_utc,
        CAST(slot_start_utc AT TIME ZONE 'UTC' AS DATE) AS date_utc,
        hour(slot_start_utc AT TIME ZONE 'UTC') AS hour_utc,
        slot_start_utc AT TIME ZONE 'America/New_York' AS ny_ts
    FROM slots
),
classified AS (
    SELECT
        l.*,
        hour(ny_ts) * 60 + minute(ny_ts) AS ny_minute,
        (isodow(ny_ts) >= 6 OR h.holiday_date IS NOT NULL) AS ny_closed_day,
        (h.holiday_date IS NOT NULL) AS ny_holiday
    FROM local_time AS l
    LEFT JOIN {{ ref('nyse_holidays') }} AS h
        ON CAST(l.ny_ts AS DATE) = h.holiday_date
),
sessions AS (
    SELECT
        *,
        CASE
            WHEN ny_closed_day THEN 5
            WHEN ny_minute >= 240 AND ny_minute < 570 THEN 1
            WHEN ny_minute >= 570 AND ny_minute < 960 THEN 2
            WHEN ny_minute >= 960 AND ny_minute < 1200 THEN 3
            ELSE 4
        END AS session_order,
        CASE
            WHEN hour_utc < 8 THEN 1
            WHEN hour_utc < 13 THEN 2
            WHEN hour_utc < 17 THEN 3
            ELSE 4
        END AS fx_order
    FROM classified
)
SELECT
    {{ gold_time_id('slot_start_utc') }} AS time_id,
    slot_start_utc,
    date_utc,
    CAST(year(date_utc) AS SMALLINT) AS year,
    CAST(quarter(date_utc) AS SMALLINT) AS quarter,
    year(date_utc) || '-Q' || quarter(date_utc) AS year_quarter,
    CAST(month(date_utc) AS SMALLINT) AS month,
    monthname(date_utc) AS month_name,
    strftime(date_utc, '%Y-%m') AS year_month,
    dayname(date_utc) AS day_of_week,
    CAST(isodow(date_utc) AS SMALLINT) AS day_of_week_num,
    CASE WHEN isodow(date_utc) >= 6 THEN 'Weekend' ELSE 'Weekday' END AS day_type,
    CAST(hour(ny_ts) AS SMALLINT) AS hour_us_eastern,
    CASE WHEN ny_holiday THEN 'NYSE Holiday' ELSE 'Regular Day' END AS us_holiday_status,
    CASE WHEN session_order = 2 THEN 'Market Open' ELSE 'Market Closed' END AS us_market_status,
    list_extract(
        ['Pre-Market', 'Regular Session', 'After-Hours', 'Overnight (Closed)', 'Weekend / Holiday'],
        session_order
    ) AS us_market_session,
    CAST(session_order AS SMALLINT) AS us_market_session_order,
    list_extract(['Asia', 'London', 'London–New York Overlap', 'New York'], fx_order) AS global_fx_session,
    CAST(fx_order AS SMALLINT) AS global_fx_session_order
FROM sessions
ORDER BY slot_start_utc
