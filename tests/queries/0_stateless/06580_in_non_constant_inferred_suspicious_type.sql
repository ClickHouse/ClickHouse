-- A non-constant `IN` casts its elements to a type that the analyzer infers. That type is not checked as a type written in the query.

SET allow_suspicious_low_cardinality_types = 0, allow_suspicious_fixed_string_types = 0;

SELECT [toLowCardinality(toUInt8(1))] IN ([toLowCardinality(materialize(true))], [toLowCardinality(false)]);
SELECT [toLowCardinality(toUInt8(2))] IN ([toLowCardinality(materialize(true))], [toLowCardinality(false)]);
SELECT nullIn(toLowCardinality(toUInt8(1)), (toLowCardinality(materialize(true)), toLowCardinality(false)));
SELECT (toUInt8(1), toFixedString('a', 300)) IN ((materialize(true), toFixedString('a', 300)), (false, toFixedString('b', 300)));
SELECT toFixedString('a', 300) IN (materialize(toFixedString('a', 300)), toFixedString('b', 300));
SELECT toLowCardinality(toDate('2020-01-01')) IN materialize('2020-01-01');
SELECT toLowCardinality(toUInt64(1577923200)) IN (materialize(toDateTime64('2020-01-02 00:00:00', 0, 'UTC')), NULL);
SELECT (toLowCardinality(toUInt8(1)), toUInt8(2)) IN (materialize(toNullable('(1,2)')), (toLowCardinality(toUInt8(5)), toUInt8(6)));

DROP TABLE IF EXISTS t_in_inferred;
CREATE TABLE t_in_inferred (id LowCardinality(UInt32), other LowCardinality(UInt32), n UInt32) ENGINE = MergeTree ORDER BY tuple()
SETTINGS allow_suspicious_low_cardinality_types = 1;
INSERT INTO t_in_inferred SELECT number, number % 2, number FROM numbers(6);

SELECT count() FROM t_in_inferred WHERE id IN (other);
SELECT count() FROM t_in_inferred WHERE id NOT IN (other);
SELECT count() FROM t_in_inferred WHERE (id, n) IN ((other, 1), (other, n));
SELECT count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_inferred) WHERE id IN (other);

DROP TABLE t_in_inferred;

-- A type written in the query is still checked.
SELECT CAST(1, 'LowCardinality(UInt8)'); -- { serverError SUSPICIOUS_TYPE_FOR_LOW_CARDINALITY }

-- The time zone of an element and, with `cast_keep_nullable`, its `NULL` are kept as by `CAST`.
SELECT toDate('2020-01-02') IN (materialize(toDateTime64('2020-01-02 00:00:00', 6, 'Asia/Tokyo')), toDateTime64('2021-01-01 00:00:00', 6)) SETTINGS session_timezone = 'UTC';
SELECT (1, 2) IN ((materialize(1), 2), materialize(CAST(NULL, 'Nullable(String)'))) SETTINGS cast_keep_nullable = 1;
SELECT toLowCardinality(toDateTime('2020-01-02 00:00:00')) IN (materialize(toLowCardinality(toDateTime('2020-01-02 00:00:00', 'UTC'))), toLowCardinality(toDateTime('2020-01-03 00:00:00', 'UTC'))) SETTINGS session_timezone = 'UTC';
SELECT (toLowCardinality(toUInt8(1)), toUInt8(2)) IN (materialize(toNullable('(1,2)')), (toLowCardinality(toUInt8(5)), toUInt8(6))) SETTINGS cast_keep_nullable = 1;
