SET session_timezone = 'Asia/Tokyo';

SELECT
    toFloat64(toDateTime64(toDate('1970-01-01'), 0)) AS from_date,
    toFloat64(toDateTime64(toDate32('1970-01-01'), 0)) AS from_date32,
    toDateTime64(toDate('1970-01-01'), 3) AS dir_cast,
    CAST(toDate('1970-01-01'), 'DateTime64(3)') AS cast_direct;

SELECT materialize(toDate('1970-01-01')) = toDateTime64('1970-01-01 00:00:00', 0);
SELECT toDateTime64('1970-01-01 00:00:00', 0) IN (toDate('1970-01-01'));

DROP TABLE IF EXISTS t_date_to_datetime64_epoch;
CREATE TABLE t_date_to_datetime64_epoch (x DateTime64(0)) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 1;
INSERT INTO t_date_to_datetime64_epoch SELECT toDateTime64(arrayJoin([-32400, 0, 54000]), 0);
SELECT x FROM t_date_to_datetime64_epoch WHERE x = toDate('1970-01-01');
SELECT x FROM t_date_to_datetime64_epoch WHERE x IN (toDate('1970-01-01'));
DROP TABLE t_date_to_datetime64_epoch;

SELECT toDate('1970-01-01') + toTime64('01:00:00', 3), toTime64('01:00:00', 3) + toDate('1970-01-01'), toDate32('1970-01-01') + toTime64('01:00:00', 3);
