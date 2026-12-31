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

SELECT 'NULL values stay out of the frames of the other rows';
SELECT x, count() OVER (ORDER BY x NULLS FIRST RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)
FROM (SELECT arrayJoin([NULL, toUInt64(0), toUInt64(1)]) AS x) ORDER BY x NULLS FIRST;
SELECT x, count() OVER (ORDER BY x RANGE BETWEEN CURRENT ROW AND 1 FOLLOWING)
FROM (SELECT arrayJoin([18446744073709551614, 18446744073709551615, NULL]) AS x) ORDER BY x;

SELECT 'The query is sent to another server';
SELECT u64, count() OVER (ORDER BY u64 RANGE BETWEEN 3 PRECEDING AND 3 FOLLOWING)
FROM remote('127.0.0.2', currentDatabase(), edges) ORDER BY u64
SETTINGS prefer_localhost_replica = 0;

SELECT 'An Int64 offset on a DateTime column and an INTERVAL offset on a DateTime64 column';
SELECT groupArray(c) FROM (SELECT count() OVER (ORDER BY toDateTime(number, 'UTC') RANGE BETWEEN toInt64(2) PRECEDING AND CURRENT ROW) AS c FROM numbers(4));
SELECT groupArray(c) FROM (SELECT count() OVER (ORDER BY toDateTime64(number / 4, 3, 'UTC') RANGE BETWEEN INTERVAL 500 MILLISECOND PRECEDING AND CURRENT ROW) AS c FROM numbers(4));

SELECT 'INTERVAL offsets longer than 400 years on a Date32 column';
SELECT groupArray(d), groupArray(y) FROM (SELECT
    count() OVER (ORDER BY toDate32(number) RANGE BETWEEN INTERVAL 200000 DAY PRECEDING AND CURRENT ROW) AS d,
    count() OVER (ORDER BY toDate32(number) RANGE BETWEEN INTERVAL 1000000 YEAR PRECEDING AND CURRENT ROW) AS y
FROM numbers(4));

SELECT 'An offset that a Decimal column cannot hold is rejected';
SELECT count() OVER (ORDER BY toDecimal32(number, 8) RANGE BETWEEN 30 PRECEDING AND CURRENT ROW) FROM numbers(3); -- { serverError ARGUMENT_OUT_OF_BOUND }

SELECT 'A frame bound past the range of a Decimal column is not an error for a function that ignores the frame';
SELECT row_number() OVER (ORDER BY toDecimal128(number + 9, 37) RANGE BETWEEN CURRENT ROW AND 9 FOLLOWING) FROM numbers(1);

DROP TABLE edges;

-- Bounds between adjacent BFloat16 keys must not be truncated onto the previous or next key.
SELECT k,
    count() OVER (ORDER BY k RANGE BETWEEN 1 PRECEDING AND CURRENT ROW),
    count() OVER (ORDER BY k RANGE BETWEEN CURRENT ROW AND 1 FOLLOWING),
    count() OVER (ORDER BY k RANGE BETWEEN 4 PRECEDING AND 4 FOLLOWING)
FROM (SELECT arrayJoin([toBFloat16(-1004), toBFloat16(-1000), toBFloat16(1000), toBFloat16(1004)]) AS k)
ORDER BY k;

-- Preserve the original nullable key and peers when comparing in descending order.
SELECT k, toTypeName(k),
    count() OVER (ORDER BY k DESC NULLS LAST RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING)
FROM (SELECT arrayJoin([toBFloat16(1004), toBFloat16(1000), toBFloat16(1000), NULL]) AS k)
ORDER BY k DESC NULLS LAST;
