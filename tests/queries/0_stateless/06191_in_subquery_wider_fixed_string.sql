-- #142071: a FixedString(M) value is a member of a FixedString(N < M) subquery set when its bytes past N are zero.
SELECT toFixedString('a', 8) IN (SELECT toFixedString('a', 4));
SELECT toFixedString('abcd', 8) IN (SELECT toFixedString('abcd', 4));
SELECT toFixedString('a\0b', 8) IN (SELECT toFixedString('a\0b', 4));
SELECT toFixedString('abcdx', 8) IN (SELECT toFixedString('abcd', 4));
SELECT toFixedString(concat('a', repeat('\0', 6), 'x'), 8) IN (SELECT toFixedString('a', 4));
SELECT toFixedString('a', 8) NOT IN (SELECT toFixedString('a', 4)), toFixedString('abcdx', 8) NOT IN (SELECT toFixedString('abcd', 4));

-- Column input, several rows.
SELECT groupArray(k IN (SELECT toFixedString('a', 4))) FROM (SELECT arrayJoin([toFixedString('a', 8), toFixedString('ab', 8), toFixedString('abcdx', 8)]) AS k);

-- Nullable and LowCardinality.
SELECT toNullable(toFixedString('a', 8)) IN (SELECT toFixedString('a', 4));
SELECT toFixedString('a', 8) IN (SELECT toNullable(toFixedString('a', 4)));
SELECT toLowCardinality(toFixedString('a', 8)) IN (SELECT toFixedString('a', 4));
SELECT toFixedString('a', 8) IN (SELECT toLowCardinality(toFixedString('a', 4)));
SELECT toNullable(toFixedString('a', 8)) IN (SELECT toNullable(toFixedString('a', 4))) SETTINGS transform_null_in = 1;
SELECT CAST(NULL AS Nullable(FixedString(8))) IN (SELECT CAST(NULL AS Nullable(FixedString(4)))) SETTINGS transform_null_in = 1;
SELECT CAST(NULL AS Nullable(FixedString(8))) IN (SELECT CAST(NULL AS Nullable(FixedString(4)))) SETTINGS transform_null_in = 0;
-- A NULL produced by `nullIf` keeps the bytes of the value it replaced.
SELECT nullIf(toFixedString('abcdx', 8), toFixedString('abcdx', 8)) IN (SELECT CAST(NULL AS Nullable(FixedString(4)))) SETTINGS transform_null_in = 1;
SELECT tuple(nullIf(toFixedString('abcdx', 8), toFixedString('abcdx', 8)), 1) IN (SELECT tuple(CAST(NULL AS Nullable(FixedString(4))), 1));

-- Tuples: two key columns, and one Tuple key column.
SELECT (toFixedString('a', 8), 1) IN (SELECT toFixedString('a', 4), 1);
SELECT tuple(toFixedString('a', 8), 1) IN (SELECT tuple(toFixedString('a', 4), 1));
SELECT tuple(toFixedString('abcdx', 8), 1) IN (SELECT tuple(toFixedString('abcd', 4), 1));
SELECT tuple(toNullable(toFixedString('a', 8)), 1) IN (SELECT tuple(toNullable(toFixedString('a', 4)), 1));
SELECT tuple(toFixedString('a', 8), 1) IN (SELECT tuple(toLowCardinality(toFixedString('a', 4)), 1));
SELECT tuple(toFixedString('abcdx', 8), 1) IN (SELECT tuple(toLowCardinality(toFixedString('abcd', 4)), 1));
SELECT CAST((toFixedString('a', 8), 1), 'Tuple(s FixedString(8), n UInt8)') IN (SELECT CAST((toFixedString('a', 4), 1), 'Tuple(s FixedString(4), n UInt8)'));

-- Variant: `nullIn` and tuple elements get no default implementation for Variant.
SELECT CAST(toFixedString('a', 8), 'Variant(FixedString(8), UInt64)') IN (SELECT toFixedString('a', 4)) SETTINGS transform_null_in = 1;
SELECT CAST(toFixedString('abcdx', 8), 'Variant(FixedString(8), UInt64)') IN (SELECT toFixedString('abcd', 4)) SETTINGS transform_null_in = 1;
SELECT tuple(CAST(toFixedString('a', 8), 'Variant(FixedString(8), UInt64)'), 1) IN (SELECT tuple(toFixedString('a', 4), 1));
SELECT tuple(CAST(toFixedString('abcdx', 8), 'Variant(FixedString(8), UInt64)'), 1) IN (SELECT tuple(toFixedString('abcd', 4), 1));
SELECT groupArray(v IN (SELECT arrayJoin([toFixedString('a', 4), toFixedString('b', 4)])))
FROM (SELECT arrayJoin([1::UInt64::Variant(FixedString(8), UInt64), NULL, toFixedString(concat('a', repeat('\0', 6), 'x'), 8), toFixedString('a', 8), toFixedString('b', 8)]) AS v)
SETTINGS transform_null_in = 1;
SELECT CAST(NULL, 'Variant(FixedString(8), UInt64)') IN (SELECT CAST(NULL AS Nullable(FixedString(4)))) SETTINGS transform_null_in = 1;
SELECT CAST(toFixedString('a', 8), 'Variant(FixedString(4), FixedString(8))') IN (SELECT toFixedString('a', 4)) FORMAT Null SETTINGS transform_null_in = 1, allow_suspicious_variant_types = 1;

-- A narrower value against a wider set already matched.
SELECT toFixedString('a', 4) IN (SELECT toFixedString('a', 8));

-- Set table.
DROP TABLE IF EXISTS set_fs4;
CREATE TABLE set_fs4 (k FixedString(4)) ENGINE = Set;
INSERT INTO set_fs4 VALUES ('a');
SELECT toFixedString('a', 8) IN set_fs4;
DROP TABLE set_fs4;

-- The same rows with and without the primary key and with a bloom_filter index.
DROP TABLE IF EXISTS t_fs8;
CREATE TABLE t_fs8 (k FixedString(8), v FixedString(8), INDEX idx v TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_fs8 SELECT k, k FROM (SELECT arrayJoin(['a', 'b', 'abcdx']) AS k);
SELECT count() FROM t_fs8 WHERE k IN (SELECT toFixedString('a', 4));
SELECT count() FROM t_fs8 WHERE k IN (SELECT toFixedString('a', 4)) SETTINGS use_primary_key = 0;
SELECT count() FROM t_fs8 WHERE v IN (SELECT toFixedString('a', 4));
SELECT count() FROM t_fs8 WHERE v IN (SELECT toFixedString('a', 4)) SETTINGS use_skip_indexes = 0;
DROP TABLE t_fs8;
