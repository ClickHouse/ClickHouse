-- A RANGE frame with a number offset holds the rows whose ORDER BY value lies in the range computed in a wider type.
-- This is checked near both ends of every integer type, where the value shifted by the offset does not fit the type.

CREATE TABLE edges
(
    u8 UInt8, i8 Int8, u16 UInt16, i16 Int16, u32 UInt32, i32 Int32, u64 UInt64, i64 Int64, i128 Int128
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO edges SELECT
    [0, 1, 2, 4, 251, 253, 254, 255][number + 1],
    [-128, -127, -126, -124, 123, 125, 126, 127][number + 1],
    [0, 1, 2, 4, 65531, 65533, 65534, 65535][number + 1],
    [-32768, -32767, -32766, -32764, 32763, 32765, 32766, 32767][number + 1],
    [0, 1, 2, 4, 4294967291, 4294967293, 4294967294, 4294967295][number + 1],
    [-2147483648, -2147483647, -2147483646, -2147483644, 2147483643, 2147483645, 2147483646, 2147483647][number + 1],
    [0, 1, 2, 4, 18446744073709551611, 18446744073709551613, 18446744073709551614, 18446744073709551615][number + 1],
    [-9223372036854775808, -9223372036854775807, -9223372036854775806, -9223372036854775804,
        9223372036854775803, 9223372036854775805, 9223372036854775806, 9223372036854775807][number + 1],
    arrayConcat(
        arrayMap(x -> toInt128('-170141183460469231731687303715884105728') + x, [0, 1, 2, 4]),
        arrayMap(x -> toInt128('170141183460469231731687303715884105727') - x, [4, 2, 1, 0]))[number + 1]
FROM numbers(8);

SELECT 'UInt8',
    min(preceding = arrayCount(x -> x BETWEEN w - 3 AND w, ws)),
    min(following = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(before_row = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws)),
    min(after_row = arrayCount(x -> x BETWEEN w + 1 AND w + 3, ws)),
    min(preceding_desc = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(after_row_desc = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws))
FROM
(
    SELECT
        toInt256(u8) AS w,
        (SELECT groupArray(toInt256(u8)) FROM edges) AS ws,
        count() OVER (ORDER BY u8 RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding,
        count() OVER (ORDER BY u8 RANGE BETWEEN CURRENT ROW AND 3 FOLLOWING) AS following,
        count() OVER (ORDER BY u8 RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING) AS before_row,
        count() OVER (ORDER BY u8 RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row,
        count() OVER (ORDER BY u8 DESC RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding_desc,
        count() OVER (ORDER BY u8 DESC RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row_desc
    FROM edges
);

SELECT 'Int8',
    min(preceding = arrayCount(x -> x BETWEEN w - 3 AND w, ws)),
    min(following = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(before_row = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws)),
    min(after_row = arrayCount(x -> x BETWEEN w + 1 AND w + 3, ws)),
    min(preceding_desc = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(after_row_desc = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws))
FROM
(
    SELECT
        toInt256(i8) AS w,
        (SELECT groupArray(toInt256(i8)) FROM edges) AS ws,
        count() OVER (ORDER BY i8 RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding,
        count() OVER (ORDER BY i8 RANGE BETWEEN CURRENT ROW AND 3 FOLLOWING) AS following,
        count() OVER (ORDER BY i8 RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING) AS before_row,
        count() OVER (ORDER BY i8 RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row,
        count() OVER (ORDER BY i8 DESC RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding_desc,
        count() OVER (ORDER BY i8 DESC RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row_desc
    FROM edges
);

SELECT 'UInt16',
    min(preceding = arrayCount(x -> x BETWEEN w - 3 AND w, ws)),
    min(following = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(before_row = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws)),
    min(after_row = arrayCount(x -> x BETWEEN w + 1 AND w + 3, ws)),
    min(preceding_desc = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(after_row_desc = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws))
FROM
(
    SELECT
        toInt256(u16) AS w,
        (SELECT groupArray(toInt256(u16)) FROM edges) AS ws,
        count() OVER (ORDER BY u16 RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding,
        count() OVER (ORDER BY u16 RANGE BETWEEN CURRENT ROW AND 3 FOLLOWING) AS following,
        count() OVER (ORDER BY u16 RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING) AS before_row,
        count() OVER (ORDER BY u16 RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row,
        count() OVER (ORDER BY u16 DESC RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding_desc,
        count() OVER (ORDER BY u16 DESC RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row_desc
    FROM edges
);

SELECT 'Int16',
    min(preceding = arrayCount(x -> x BETWEEN w - 3 AND w, ws)),
    min(following = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(before_row = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws)),
    min(after_row = arrayCount(x -> x BETWEEN w + 1 AND w + 3, ws)),
    min(preceding_desc = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(after_row_desc = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws))
FROM
(
    SELECT
        toInt256(i16) AS w,
        (SELECT groupArray(toInt256(i16)) FROM edges) AS ws,
        count() OVER (ORDER BY i16 RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding,
        count() OVER (ORDER BY i16 RANGE BETWEEN CURRENT ROW AND 3 FOLLOWING) AS following,
        count() OVER (ORDER BY i16 RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING) AS before_row,
        count() OVER (ORDER BY i16 RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row,
        count() OVER (ORDER BY i16 DESC RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding_desc,
        count() OVER (ORDER BY i16 DESC RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row_desc
    FROM edges
);

SELECT 'UInt32',
    min(preceding = arrayCount(x -> x BETWEEN w - 3 AND w, ws)),
    min(following = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(before_row = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws)),
    min(after_row = arrayCount(x -> x BETWEEN w + 1 AND w + 3, ws)),
    min(preceding_desc = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(after_row_desc = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws))
FROM
(
    SELECT
        toInt256(u32) AS w,
        (SELECT groupArray(toInt256(u32)) FROM edges) AS ws,
        count() OVER (ORDER BY u32 RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding,
        count() OVER (ORDER BY u32 RANGE BETWEEN CURRENT ROW AND 3 FOLLOWING) AS following,
        count() OVER (ORDER BY u32 RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING) AS before_row,
        count() OVER (ORDER BY u32 RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row,
        count() OVER (ORDER BY u32 DESC RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding_desc,
        count() OVER (ORDER BY u32 DESC RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row_desc
    FROM edges
);

SELECT 'Int32',
    min(preceding = arrayCount(x -> x BETWEEN w - 3 AND w, ws)),
    min(following = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(before_row = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws)),
    min(after_row = arrayCount(x -> x BETWEEN w + 1 AND w + 3, ws)),
    min(preceding_desc = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(after_row_desc = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws))
FROM
(
    SELECT
        toInt256(i32) AS w,
        (SELECT groupArray(toInt256(i32)) FROM edges) AS ws,
        count() OVER (ORDER BY i32 RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding,
        count() OVER (ORDER BY i32 RANGE BETWEEN CURRENT ROW AND 3 FOLLOWING) AS following,
        count() OVER (ORDER BY i32 RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING) AS before_row,
        count() OVER (ORDER BY i32 RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row,
        count() OVER (ORDER BY i32 DESC RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding_desc,
        count() OVER (ORDER BY i32 DESC RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row_desc
    FROM edges
);

SELECT 'UInt64',
    min(preceding = arrayCount(x -> x BETWEEN w - 3 AND w, ws)),
    min(following = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(before_row = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws)),
    min(after_row = arrayCount(x -> x BETWEEN w + 1 AND w + 3, ws)),
    min(preceding_desc = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(after_row_desc = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws))
FROM
(
    SELECT
        toInt256(u64) AS w,
        (SELECT groupArray(toInt256(u64)) FROM edges) AS ws,
        count() OVER (ORDER BY u64 RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding,
        count() OVER (ORDER BY u64 RANGE BETWEEN CURRENT ROW AND 3 FOLLOWING) AS following,
        count() OVER (ORDER BY u64 RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING) AS before_row,
        count() OVER (ORDER BY u64 RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row,
        count() OVER (ORDER BY u64 DESC RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding_desc,
        count() OVER (ORDER BY u64 DESC RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row_desc
    FROM edges
);

SELECT 'Int64',
    min(preceding = arrayCount(x -> x BETWEEN w - 3 AND w, ws)),
    min(following = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(before_row = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws)),
    min(after_row = arrayCount(x -> x BETWEEN w + 1 AND w + 3, ws)),
    min(preceding_desc = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(after_row_desc = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws))
FROM
(
    SELECT
        toInt256(i64) AS w,
        (SELECT groupArray(toInt256(i64)) FROM edges) AS ws,
        count() OVER (ORDER BY i64 RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding,
        count() OVER (ORDER BY i64 RANGE BETWEEN CURRENT ROW AND 3 FOLLOWING) AS following,
        count() OVER (ORDER BY i64 RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING) AS before_row,
        count() OVER (ORDER BY i64 RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row,
        count() OVER (ORDER BY i64 DESC RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding_desc,
        count() OVER (ORDER BY i64 DESC RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row_desc
    FROM edges
);

SELECT 'Int128',
    min(preceding = arrayCount(x -> x BETWEEN w - 3 AND w, ws)),
    min(following = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(before_row = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws)),
    min(after_row = arrayCount(x -> x BETWEEN w + 1 AND w + 3, ws)),
    min(preceding_desc = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(after_row_desc = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws))
FROM
(
    SELECT
        toInt256(i128) AS w,
        (SELECT groupArray(toInt256(i128)) FROM edges) AS ws,
        count() OVER (ORDER BY i128 RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding,
        count() OVER (ORDER BY i128 RANGE BETWEEN CURRENT ROW AND 3 FOLLOWING) AS following,
        count() OVER (ORDER BY i128 RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING) AS before_row,
        count() OVER (ORDER BY i128 RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row,
        count() OVER (ORDER BY i128 DESC RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding_desc,
        count() OVER (ORDER BY i128 DESC RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row_desc
    FROM edges
);

-- The same for the types that are stored as integers: a number offset is in days for Date and Date32, in seconds
-- for DateTime, and in the numbers of the values for Enum and Bool.

CREATE TABLE integer_like
(
    d Date, d32 Date32, ts DateTime('UTC'), e Enum8('a' = -128, 'b' = -127, 'c' = -126, 'd' = -124, 'w' = 123, 'x' = 125, 'y' = 126, 'z' = 127), b Bool
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO integer_like SELECT
    toDate([0, 1, 2, 4, 65531, 65533, 65534, 65535][number + 1]),
    toDate32('2024-01-01') + [0, 1, 2, 4, 10, 12, 13, 14][number + 1],
    toDateTime([0, 1, 2, 4, 4294967291, 4294967293, 4294967294, 4294967295][number + 1], 'UTC'),
    ['a', 'b', 'c', 'd', 'w', 'x', 'y', 'z'][number + 1],
    number % 2
FROM numbers(8);

SELECT 'Date',
    min(preceding = arrayCount(x -> x BETWEEN w - 3 AND w, ws)),
    min(following = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(before_row = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws)),
    min(after_row = arrayCount(x -> x BETWEEN w + 1 AND w + 3, ws)),
    min(preceding_desc = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(after_row_desc = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws))
FROM
(
    SELECT
        toInt64(toUInt16(d)) AS w,
        (SELECT groupArray(toInt64(toUInt16(d))) FROM integer_like) AS ws,
        count() OVER (ORDER BY d RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding,
        count() OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND 3 FOLLOWING) AS following,
        count() OVER (ORDER BY d RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING) AS before_row,
        count() OVER (ORDER BY d RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row,
        count() OVER (ORDER BY d DESC RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding_desc,
        count() OVER (ORDER BY d DESC RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row_desc
    FROM integer_like
);

SELECT 'Date32',
    min(preceding = arrayCount(x -> x BETWEEN w - 3 AND w, ws)),
    min(following = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(before_row = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws)),
    min(after_row = arrayCount(x -> x BETWEEN w + 1 AND w + 3, ws)),
    min(preceding_desc = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(after_row_desc = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws))
FROM
(
    SELECT
        toInt64(toInt32(d32)) AS w,
        (SELECT groupArray(toInt64(toInt32(d32))) FROM integer_like) AS ws,
        count() OVER (ORDER BY d32 RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding,
        count() OVER (ORDER BY d32 RANGE BETWEEN CURRENT ROW AND 3 FOLLOWING) AS following,
        count() OVER (ORDER BY d32 RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING) AS before_row,
        count() OVER (ORDER BY d32 RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row,
        count() OVER (ORDER BY d32 DESC RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding_desc,
        count() OVER (ORDER BY d32 DESC RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row_desc
    FROM integer_like
);

SELECT 'DateTime',
    min(preceding = arrayCount(x -> x BETWEEN w - 3 AND w, ws)),
    min(following = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(before_row = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws)),
    min(after_row = arrayCount(x -> x BETWEEN w + 1 AND w + 3, ws)),
    min(preceding_desc = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(after_row_desc = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws))
FROM
(
    SELECT
        toInt64(toUInt32(ts)) AS w,
        (SELECT groupArray(toInt64(toUInt32(ts))) FROM integer_like) AS ws,
        count() OVER (ORDER BY ts RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding,
        count() OVER (ORDER BY ts RANGE BETWEEN CURRENT ROW AND 3 FOLLOWING) AS following,
        count() OVER (ORDER BY ts RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING) AS before_row,
        count() OVER (ORDER BY ts RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row,
        count() OVER (ORDER BY ts DESC RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding_desc,
        count() OVER (ORDER BY ts DESC RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row_desc
    FROM integer_like
);

SELECT 'Enum8',
    min(preceding = arrayCount(x -> x BETWEEN w - 3 AND w, ws)),
    min(following = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(before_row = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws)),
    min(after_row = arrayCount(x -> x BETWEEN w + 1 AND w + 3, ws)),
    min(preceding_desc = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(after_row_desc = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws))
FROM
(
    SELECT
        toInt64(CAST(e, 'Int8')) AS w,
        (SELECT groupArray(toInt64(CAST(e, 'Int8'))) FROM integer_like) AS ws,
        count() OVER (ORDER BY e RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding,
        count() OVER (ORDER BY e RANGE BETWEEN CURRENT ROW AND 3 FOLLOWING) AS following,
        count() OVER (ORDER BY e RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING) AS before_row,
        count() OVER (ORDER BY e RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row,
        count() OVER (ORDER BY e DESC RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding_desc,
        count() OVER (ORDER BY e DESC RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row_desc
    FROM integer_like
);

SELECT 'Bool',
    min(preceding = arrayCount(x -> x BETWEEN w - 3 AND w, ws)),
    min(following = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(before_row = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws)),
    min(after_row = arrayCount(x -> x BETWEEN w + 1 AND w + 3, ws)),
    min(preceding_desc = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(after_row_desc = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws))
FROM
(
    SELECT
        toInt64(toUInt8(b)) AS w,
        (SELECT groupArray(toInt64(toUInt8(b))) FROM integer_like) AS ws,
        count() OVER (ORDER BY b RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding,
        count() OVER (ORDER BY b RANGE BETWEEN CURRENT ROW AND 3 FOLLOWING) AS following,
        count() OVER (ORDER BY b RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING) AS before_row,
        count() OVER (ORDER BY b RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row,
        count() OVER (ORDER BY b DESC RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS preceding_desc,
        count() OVER (ORDER BY b DESC RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_row_desc
    FROM integer_like
);

-- Decimal and DateTime64 columns work as the ORDER BY of a RANGE frame with a number offset.
-- The number is in the units of the value for Decimal and in seconds for DateTime64.

CREATE TABLE fractions (dec Decimal64(2), ts64 DateTime64(3, 'UTC')) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO fractions SELECT toDecimal64(number * 0.25, 2), toDateTime64(1704067200 + number * 0.25, 3, 'UTC') FROM numbers(20);

SELECT 'Decimal64',
    min(preceding = arrayCount(x -> x BETWEEN w - 100 AND w, ws)),
    min(after_row = arrayCount(x -> x BETWEEN w + 1 AND w + 100, ws))
FROM
(
    SELECT
        toInt64(dec * 100) AS w,
        (SELECT groupArray(toInt64(dec * 100)) FROM fractions) AS ws,
        count() OVER (ORDER BY dec RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS preceding,
        count() OVER (ORDER BY dec RANGE BETWEEN CURRENT ROW AND 1 FOLLOWING) - 1 AS after_row
    FROM fractions
);

SELECT 'DateTime64',
    min(preceding = arrayCount(x -> x BETWEEN w - 1000 AND w, ws)),
    min(after_row = arrayCount(x -> x BETWEEN w + 1 AND w + 1000, ws))
FROM
(
    SELECT
        toUnixTimestamp64Milli(ts64) AS w,
        (SELECT groupArray(toUnixTimestamp64Milli(ts64)) FROM fractions) AS ws,
        count() OVER (ORDER BY ts64 RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS preceding,
        count() OVER (ORDER BY ts64 RANGE BETWEEN CURRENT ROW AND 1 FOLLOWING) - 1 AS after_row
    FROM fractions
);

-- An offset of any integer type is accepted when its value fits the type of the ORDER BY column.

SELECT 'Int64 offset',
    min(preceding = arrayCount(x -> x BETWEEN w - 3 AND w, ws))
FROM
(
    SELECT
        toInt64(toUInt32(ts)) AS w,
        (SELECT groupArray(toInt64(toUInt32(ts))) FROM integer_like) AS ws,
        count() OVER (ORDER BY ts RANGE BETWEEN toInt64(3) PRECEDING AND CURRENT ROW) AS preceding
    FROM integer_like
);

SELECT count() OVER (ORDER BY u8 RANGE BETWEEN 256 PRECEDING AND CURRENT ROW) FROM edges; -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT count() OVER (ORDER BY i8 RANGE BETWEEN CURRENT ROW AND 128 FOLLOWING) FROM edges; -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT count() OVER (ORDER BY d RANGE BETWEEN 65536 PRECEDING AND CURRENT ROW) FROM integer_like; -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT count() OVER (ORDER BY toString(u8) RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM edges; -- { serverError NOT_IMPLEMENTED }

-- The result does not depend on whether the query is sent to another server as text or as a serialized plan.

SELECT 'remote',
    (
        SELECT sum(cityHash64(u64, c))
        FROM (SELECT u64, count() OVER (ORDER BY u64 RANGE BETWEEN 3 PRECEDING AND 3 FOLLOWING) AS c FROM remote('127.0.0.2', currentDatabase(), edges))
    )
    =
    (
        SELECT sum(cityHash64(u64, c))
        FROM (SELECT u64, count() OVER (ORDER BY u64 RANGE BETWEEN 3 PRECEDING AND 3 FOLLOWING) AS c FROM edges)
    )
SETTINGS prefer_localhost_replica = 0;

SELECT 'remote, serialized plan',
    (
        SELECT sum(cityHash64(u64, c))
        FROM (SELECT u64, count() OVER (ORDER BY u64 RANGE BETWEEN 3 PRECEDING AND 3 FOLLOWING) AS c FROM remote('127.0.0.2', currentDatabase(), edges))
    )
    =
    (
        SELECT sum(cityHash64(u64, c))
        FROM (SELECT u64, count() OVER (ORDER BY u64 RANGE BETWEEN 3 PRECEDING AND 3 FOLLOWING) AS c FROM edges)
    )
SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0, enable_parallel_replicas = 0;
