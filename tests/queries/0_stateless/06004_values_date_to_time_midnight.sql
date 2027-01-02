-- A `Date` or `Date32` materialized into `Time` or `Time64` is midnight, as `CAST` gives,
-- not the timestamp of the day read as a number of seconds.
-- https://github.com/ClickHouse/ClickHouse/issues/136699

SET session_timezone = 'UTC';

SELECT CAST(toDate('1970-01-02') AS Time), CAST(toDate('2024-05-17') AS Time), CAST(toDate32('1969-12-31') AS Time64(3));

SELECT * FROM values('t Time, t64 Time64(3)',
    (toDate('1970-01-02'), toDate('1970-01-02')),
    (toDate('2024-05-17'), toDate('2024-05-17')),
    (toDate32('1970-01-03'), toDate32('1970-01-03')),
    (toDate32('1969-12-31'), toDate32('1969-12-31')));

DROP TABLE IF EXISTS t_values_date_to_time;
CREATE TABLE t_values_date_to_time (t Time, t64 Time64(3)) ENGINE = Memory;

SET input_format_values_deduce_templates_of_expressions = 0;
INSERT INTO t_values_date_to_time VALUES (CAST('1970-01-02' AS Date), CAST('1970-01-02' AS Date32));
INSERT INTO t_values_date_to_time VALUES (CAST('2024-05-17' AS Date32), CAST('2024-05-17' AS Date));
SELECT * FROM t_values_date_to_time ORDER BY ALL;

DROP TABLE t_values_date_to_time;

-- `IN` keeps comparing a `Time` with a `Date` the same way for a constant set and for a subquery.
SELECT CAST('24:00:00' AS Time) IN (toDate('1970-01-02')), CAST('24:00:00' AS Time) IN (SELECT materialize(toDate('1970-01-02')));
