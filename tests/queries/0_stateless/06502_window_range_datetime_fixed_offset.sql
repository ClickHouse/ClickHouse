-- Historical offset changes in Kolkata precede the entire `DateTime` range.
SELECT
    t,
    count() OVER (ORDER BY ts RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW) AS by_day,
    count() OVER (ORDER BY ts RANGE BETWEEN INTERVAL 24 HOUR PRECEDING AND CURRENT ROW) AS by_24h,
    count() OVER (ORDER BY ts RANGE BETWEEN INTERVAL 1 WEEK PRECEDING AND CURRENT ROW) AS by_week,
    count() OVER (ORDER BY ts RANGE BETWEEN INTERVAL 168 HOUR PRECEDING AND CURRENT ROW) AS by_168h
FROM
(
    SELECT t, toDateTime(t, 'Asia/Kolkata') AS ts
    FROM values('t UInt32', 0, 86400, 604800, 604801, 4294880895, 4294967295)
)
ORDER BY t;

SELECT count() OVER (ORDER BY toDateTime(number * 86400) RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW)
FROM numbers(3)
ORDER BY number
SETTINGS session_timezone = 'Asia/Kolkata';

-- Reject both recurring DST and a one-time offset change within the domain, even for rows far from a transition.
SELECT count() OVER (ORDER BY toDateTime(number, 'Europe/Berlin') RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW)
FROM numbers(3); -- { serverError BAD_ARGUMENTS }

SELECT count() OVER (ORDER BY toDateTime(number, 'Asia/Kathmandu') RANGE BETWEEN INTERVAL 1 WEEK PRECEDING AND CURRENT ROW)
FROM numbers(3); -- { serverError BAD_ARGUMENTS }

SELECT count() OVER (ORDER BY toDateTime64(number, 3, 'Asia/Kolkata') RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW)
FROM numbers(3); -- { serverError NOT_IMPLEMENTED }
