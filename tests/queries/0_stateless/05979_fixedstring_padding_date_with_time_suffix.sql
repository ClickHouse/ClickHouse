-- Zero padding of `FixedString` must not change whether a time suffix is accepted when converting to `Date`/`Date32`.

SELECT
    toDateOrNull(toFixedString('2024-03-20 01:02:03', 20)),
    toDateOrNull(toFixedString('2024-03-20T01:02:03', 25)),
    toDateOrNull(toFixedString('2024-03-20 01:02:03.123', 30)),
    toDate32OrNull(toFixedString('2024-03-20 01:02:03', 20)),
    toDate(toFixedString('2024-03-20 01:02:03', 20)),
    toDateOrZero(toFixedString('2024-03-20 01:02:03', 20));

SELECT
    toDateOrNull(toFixedString('2024-03-20 x', 19)),
    toDateOrNull(toFixedString('2024-03-20 01:02:03.12x', 30)),
    toDate32OrNull(toFixedString('2024-03-20 x', 19)),
    toDateOrZero(toFixedString('2024-03-20 x', 19)),
    toDateOrNull(toFixedString(concat('2024-3-20', char(0), ' 01:02:03'), 20));

SELECT
    toDateOrNull(toFixedString('2024-03-20 01:02:03', 19)),
    toDateOrNull(toFixedString('2024-03-20 01:02:03.123', 23)),
    toDateOrNull('2024-03-20 01:02:03'),
    toDateOrNull('2024-03-20 x');

-- A time of day is ignored only if the whole string is a `DateTime64`, for `String` and `FixedString` alike.
SELECT
    toDateOrNull('2024-03-20 garbage!'),
    toDateOrNull(toFixedString('2024-03-20 garbage!', 20)),
    toDate32OrNull('2024-03-20 garbage!.123'),
    toDate32OrNull(toFixedString('2024-03-20 garbage!.123', 24)),
    toDateOrNull('2024-03-20 1a:02:03'),
    toDateOrNull('2024-03-20  1:02:03'),
    toDateOrNull('2024-3-20  01:02:03'),
    toDateOrNull('2024-03-20 01:02');

SELECT
    toDateOrNull('2024-03-20 01-02-03'),
    toDateOrNull(toFixedString('2024-03-20 01-02-03', 25)),
    toDateOrNull('2024-02-29 25:00:00'),
    toDateOrNull('2024-03-20 01:02:03.123456789012');

-- A partition literal of a `Date` key is read like by `toDate`.
DROP TABLE IF EXISTS t_date_partition;
CREATE TABLE t_date_partition (d Date, x UInt8) ENGINE = MergeTree PARTITION BY d ORDER BY x;
INSERT INTO t_date_partition VALUES ('2024-03-20', 1), ('2024-03-21', 2);
ALTER TABLE t_date_partition DROP PARTITION '2024-03-20 garbage!'; -- { serverError TYPE_MISMATCH }
SELECT 'nothing dropped', groupArray(x) FROM (SELECT x FROM t_date_partition ORDER BY x);
ALTER TABLE t_date_partition DROP PARTITION '2024-03-20 01-02-03';
SELECT 'dropped', groupArray(x) FROM (SELECT x FROM t_date_partition ORDER BY x);
DROP TABLE t_date_partition;
