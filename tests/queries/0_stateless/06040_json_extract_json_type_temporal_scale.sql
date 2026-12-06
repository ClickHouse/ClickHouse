-- A stored `DateTime64` or `Time64` of a `JSON` column extracted with another scale gives the same result as the `String` input.
SET enable_time_time64_type = 1;
-- The result types have explicit time zones: without one, a `JSON` column is read in the server time zone and a `String` in `session_timezone`.
WITH
    arrayJoin(['1969-12-31 23:59:59.5', '2020-01-01 01:02:03.456789', '1900-01-01 00:00:00.000001', '2299-12-31 23:59:59.999999', '1970-01-01 00:00:00']) AS s,
    toDateTime64(s, 6, 'Asia/Kolkata') AS v,
    CAST(map('a', v)::Map(String, DateTime64(6, 'Asia/Kolkata')) AS JSON(a DateTime64(6, 'Asia/Kolkata'))) AS j,
    toJSONString(map('a', v)) AS t
SELECT s,
    JSONExtract(j, 'a', 'DateTime64(0, \'UTC\')') AS j0, JSONExtract(t, 'a', 'DateTime64(0, \'UTC\')') = j0,
    JSONExtract(j, 'a', 'DateTime64(3, \'UTC\')') AS j3, JSONExtract(t, 'a', 'DateTime64(3, \'UTC\')') = j3,
    JSONExtract(j, 'a', 'DateTime64(9, \'America/New_York\')') AS j9, JSONExtract(t, 'a', 'DateTime64(9, \'America/New_York\')') = j9;
WITH
    arrayJoin(['-01:02:03.456789', '00:00:00.5', '-00:00:00.5', '999:59:59.999999', '-999:59:59.999999', '12:00:00']) AS s,
    toTime64(s, 6) AS v,
    '{"a":"' || s || '"}' AS t,
    t::JSON(a Time64(6)) AS j
SELECT s, v,
    JSONExtract(j, 'a', 'Time64(0)') AS j0, JSONExtract(t, 'a', 'Time64(0)') = j0,
    JSONExtract(j, 'a', 'Time64(3)') AS j3, JSONExtract(t, 'a', 'Time64(3)') = j3,
    JSONExtract(j, 'a', 'Time64(9)') AS j9, JSONExtract(t, 'a', 'Time64(9)') = j9;
