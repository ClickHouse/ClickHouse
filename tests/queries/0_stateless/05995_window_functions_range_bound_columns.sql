-- A RANGE frame with a number offset near both ends of the type of the ORDER BY column,
-- where the column value shifted by the offset does not fit the type.

CREATE TABLE edges (u64 UInt64, i8 Int8) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO edges SELECT
    [0, 1, 2, 4, 18446744073709551611, 18446744073709551613, 18446744073709551614, 18446744073709551615][number + 1],
    [-128, -127, -126, -124, 123, 125, 126, 127][number + 1]
FROM numbers(8);

SELECT 'UInt64';
SELECT u64,
    count() OVER (ORDER BY u64 RANGE BETWEEN 3 PRECEDING AND CURRENT ROW),
    count() OVER (ORDER BY u64 RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING),
    count() OVER (ORDER BY u64 DESC RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING)
FROM edges ORDER BY u64;

SELECT 'Int8';
SELECT i8,
    count() OVER (ORDER BY i8 RANGE BETWEEN 3 PRECEDING AND CURRENT ROW),
    count() OVER (ORDER BY i8 RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING),
    count() OVER (ORDER BY i8 DESC RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING)
FROM edges ORDER BY i8;

SELECT 'The query is sent to another server';
SELECT u64, count() OVER (ORDER BY u64 RANGE BETWEEN 3 PRECEDING AND 3 FOLLOWING)
FROM remote('127.0.0.2', currentDatabase(), edges) ORDER BY u64
SETTINGS prefer_localhost_replica = 0;

SELECT 'An Int64 offset on a DateTime column and an INTERVAL offset on a DateTime64 column';
SELECT groupArray(c) FROM (SELECT count() OVER (ORDER BY toDateTime(number, 'UTC') RANGE BETWEEN toInt64(2) PRECEDING AND CURRENT ROW) AS c FROM numbers(4));
SELECT groupArray(c) FROM (SELECT count() OVER (ORDER BY toDateTime64(number / 4, 3, 'UTC') RANGE BETWEEN INTERVAL 500 MILLISECOND PRECEDING AND CURRENT ROW) AS c FROM numbers(4));
