-- `largestTriangleThreeBuckets` must keep the time zone of its `DateTime` and `DateTime64` arguments.

SET session_timezone = 'UTC';

SELECT toTypeName(largestTriangleThreeBuckets(2)(x, y)), largestTriangleThreeBuckets(2)(x, y)
FROM (SELECT toDateTime64('2025-01-01 00:00:00', 3, 'Asia/Tokyo') + number AS x, toFloat64(number) AS y FROM numbers(5));

SELECT toTypeName(largestTriangleThreeBuckets(2)(x, y)), largestTriangleThreeBuckets(2)(x, y)
FROM (SELECT toDateTime('2025-01-01 00:00:00', 'Asia/Tokyo') + number AS x, toFloat64(number) AS y FROM numbers(5));

SELECT toTypeName(lttb(2)(x, y)), lttb(2)(x, y)
FROM (SELECT toFloat64(number) AS x, toDateTime64('2025-01-01 00:00:00', 6, 'America/New_York') + number AS y FROM numbers(5));

SELECT toHour(lttb(2)(x, y)[1].1)
FROM (SELECT toDateTime('2025-01-01 00:00:00', 'Asia/Tokyo') + number AS x, toFloat64(number) AS y FROM numbers(5));

-- Types without a time zone are unchanged.
SELECT toTypeName(lttb(2)(x, y)), lttb(2)(x, y)
FROM (SELECT toDate('2025-01-01') + number AS x, toUInt8(number) AS y FROM numbers(5));

SELECT toTypeName(lttb(2)(x, y)), lttb(2)(x, y)
FROM (SELECT toDate32('1950-01-01') + number AS x, toFloat64(number) AS y FROM numbers(5));

-- Both coordinates keep their own time zone.
SELECT toTypeName(lttb(2)(x, y)), lttb(2)(x, y)
FROM (SELECT toDateTime('2025-01-01 00:00:00', 'Asia/Tokyo') + number AS x, toDateTime64('2025-01-01 00:00:00', 3, 'Europe/Berlin') + number AS y FROM numbers(5));

-- The time zone is kept after `-State` and `-Merge`.
SELECT toTypeName(lttbMerge(2)(s)), lttbMerge(2)(s)
FROM (SELECT lttbState(2)(x, y) AS s FROM (SELECT toDateTime('2025-01-01 00:00:00', 'Asia/Tokyo') + number AS x, toFloat64(number) AS y FROM numbers(5)));
