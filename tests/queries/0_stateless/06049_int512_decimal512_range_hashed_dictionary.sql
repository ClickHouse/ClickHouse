-- A dictionary of the `RANGE_HASHED` layouts with attributes of the 512-bit types, and a range of a 512-bit type,
-- which is not supported: the bounds of a range are stored as values of at most 256 bits.

DROP DICTIONARY IF EXISTS d_wide_range;
DROP TABLE IF EXISTS t_wide_range_source;

CREATE TABLE t_wide_range_source (id UInt64, k String, first Date, last Date, i Int512, u UInt512, d Decimal(153, 100), n Nullable(Int512), first256 Int256, last256 Int256, first512 Int512, last512 Int512)
ENGINE = MergeTree ORDER BY (id, first);

-- Two ranges for every key: [2020-01-01, 2020-06-30] and [2020-07-01, 2020-12-31].
INSERT INTO t_wide_range_source SELECT
    number % 500,
    'k' || toString(number % 500),
    if(number < 500, toDate('2020-01-01'), toDate('2020-07-01')),
    if(number < 500, toDate('2020-06-30'), toDate('2020-12-31')),
    if(number % 2 = 0, 1, -1) * bitShiftLeft(toInt512(1), number % 500) + number,
    bitShiftLeft(toUInt512(1), number % 511) + number,
    toDecimal512(number, 100) / 7 * if(number % 3 = 0, -1, 1),
    if(number % 5 = 0, NULL, -toInt512(number) * bitShiftLeft(toInt512(1), 300)),
    toInt256(number) * 10,
    toInt256(number) * 10 + 5,
    bitShiftLeft(toInt512(number), 400),
    bitShiftLeft(toInt512(number) + 1, 400)
FROM numbers(1000);

SELECT '-- RANGE_HASHED';
CREATE DICTIONARY d_wide_range (id UInt64, first Date, last Date, i Int512 DEFAULT -1, u UInt512 DEFAULT 1, d Decimal(153, 100) DEFAULT 2.5, n Nullable(Int512) DEFAULT NULL)
PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 't_wide_range_source')) LAYOUT(RANGE_HASHED()) RANGE(MIN first MAX last) LIFETIME(0);
SELECT count(), countIf(dictGet('d_wide_range', 'i', id, first) != i), countIf(dictGet('d_wide_range', 'u', id, last) != u), countIf(dictGet('d_wide_range', 'd', id, first + 10) != d),
    countIf(NOT (dictGet('d_wide_range', 'n', id, last - 10) <=> n))
FROM t_wide_range_source;
-- A key that is not there, and a date outside of the ranges of a key that is.
SELECT dictGet('d_wide_range', ('i', 'u', 'd', 'n'), toUInt64(1000000), toDate('2020-03-01')), dictGet('d_wide_range', ('i', 'u', 'd', 'n'), toUInt64(1), toDate('2021-03-01'));
SELECT dictHas('d_wide_range', toUInt64(499), toDate('2020-12-31')), dictHas('d_wide_range', toUInt64(499), toDate('2021-01-01')), dictHas('d_wide_range', toUInt64(500), toDate('2020-12-31'));
SELECT dictGetOrDefault('d_wide_range', 'i', toUInt64(1000000), toDate('2020-03-01'), bitShiftLeft(toInt512(1), 400)), dictGetOrDefault('d_wide_range', 'u', toUInt64(3), toDate('2020-03-01'), toUInt512(7));
SELECT count(), countIf(dict.i != source.i OR dict.u != source.u OR dict.d != source.d OR NOT (dict.n <=> source.n))
FROM d_wide_range AS dict INNER JOIN t_wide_range_source AS source USING (id, first);
DROP DICTIONARY d_wide_range;

SELECT '-- COMPLEX_KEY_RANGE_HASHED';
CREATE DICTIONARY d_wide_range (k String, first Date, last Date, i Int512 DEFAULT -1, u UInt512 DEFAULT 1, d Decimal(153, 100) DEFAULT 2.5, n Nullable(Int512) DEFAULT NULL)
PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 't_wide_range_source')) LAYOUT(COMPLEX_KEY_RANGE_HASHED()) RANGE(MIN first MAX last) LIFETIME(0);
SELECT count(), countIf(dictGet('d_wide_range', 'i', tuple(k), first) != i), countIf(dictGet('d_wide_range', 'u', tuple(k), last) != u), countIf(dictGet('d_wide_range', 'd', tuple(k), first + 10) != d),
    countIf(NOT (dictGet('d_wide_range', 'n', tuple(k), last - 10) <=> n))
FROM t_wide_range_source;
SELECT dictGet('d_wide_range', ('i', 'u', 'd', 'n'), tuple('missing'), toDate('2020-03-01')), dictHas('d_wide_range', tuple('k499'), toDate('2020-12-31')), dictHas('d_wide_range', tuple('k500'), toDate('2020-12-31'));
DROP DICTIONARY d_wide_range;

-- The argument of `dictGet` for the range can be of the 256-bit type of the range, but not of a 512-bit type.
SELECT '-- a range of a 256-bit type';
CREATE DICTIONARY d_wide_range (id UInt64, first256 Int256, last256 Int256, i Int512 DEFAULT -1)
PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 't_wide_range_source')) LAYOUT(RANGE_HASHED()) RANGE(MIN first256 MAX last256) LIFETIME(0);
SELECT count(), countIf(dictGet('d_wide_range', 'i', id, toInt64(first256)) != i), countIf(dictGet('d_wide_range', 'i', id, toInt64(last256)) != i), countIf(dictGet('d_wide_range', 'i', id, toInt64(first256) - 1) != -1)
FROM t_wide_range_source;
SELECT countIf(dictGet('d_wide_range', 'i', id, first256) != i), countIf(dictGet('d_wide_range', 'i', id, last256) != i), countIf(dictHas('d_wide_range', id, last256 + 1))
FROM t_wide_range_source;
SELECT dictGet('d_wide_range', 'i', toUInt64(1), toInt512(10)); -- { serverError ILLEGAL_COLUMN }
DROP DICTIONARY d_wide_range;

SELECT '-- a range of a 512-bit type';
CREATE DICTIONARY d_wide_range (id UInt64, first512 Int512, last512 Int512, i Int512 DEFAULT -1)
PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 't_wide_range_source')) LAYOUT(RANGE_HASHED()) RANGE(MIN first512 MAX last512) LIFETIME(0); -- { serverError BAD_ARGUMENTS }
CREATE DICTIONARY d_wide_range (id UInt64, first512 UInt512, last512 UInt512, i Int512 DEFAULT -1)
PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 't_wide_range_source')) LAYOUT(RANGE_HASHED()) RANGE(MIN first512 MAX last512) LIFETIME(0); -- { serverError BAD_ARGUMENTS }
CREATE DICTIONARY d_wide_range (k String, first512 Decimal(153, 100), last512 Decimal(153, 100), i Int512 DEFAULT -1)
PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 't_wide_range_source')) LAYOUT(COMPLEX_KEY_RANGE_HASHED()) RANGE(MIN first512 MAX last512) LIFETIME(0); -- { serverError BAD_ARGUMENTS }

DROP DICTIONARY IF EXISTS d_wide_range;
DROP TABLE t_wide_range_source;
