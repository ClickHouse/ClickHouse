-- `equals`, `has` and `mapContainsValue` compare an `Enum` with a floating-point or a wide integer
-- constant numerically, while the constant cannot be converted to the `Enum` to be hashed. A
-- `bloom_filter` index must not be used for such a constant instead of throwing `TYPE_MISMATCH`.
-- Each query is checked against the `use_skip_indexes = 0` oracle.

DROP TABLE IF EXISTS t_bf_enum;
CREATE TABLE t_bf_enum (e Enum8('a' = 1, 'b' = 2), INDEX bf e TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_bf_enum VALUES ('a'), ('b');

SELECT 'Enum column';
SELECT count() FROM t_bf_enum WHERE e = toFloat64(2) SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_bf_enum WHERE e = toFloat64(2);
SELECT count() FROM t_bf_enum WHERE e = toFloat64(2.5);
SELECT count() FROM t_bf_enum WHERE e = toUInt128(2) SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_bf_enum WHERE e = toUInt128(2);
SELECT count() FROM t_bf_enum WHERE e = toInt256(2);
SELECT count() FROM t_bf_enum WHERE e = 2;
DROP TABLE t_bf_enum;

DROP TABLE IF EXISTS t_bf_enum_array;
CREATE TABLE t_bf_enum_array (a Array(Enum8('a' = 1, 'b' = 2)), INDEX bf a TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_bf_enum_array VALUES (['a']), (['b']);

SELECT 'Enum array';
SELECT count() FROM t_bf_enum_array WHERE has(a, toFloat64(2)) SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_bf_enum_array WHERE has(a, toFloat64(2));
SELECT count() FROM t_bf_enum_array WHERE has(a, toUInt128(2));
SELECT count() FROM t_bf_enum_array WHERE has(a, 2);
DROP TABLE t_bf_enum_array;

DROP TABLE IF EXISTS t_bf_enum_map;
CREATE TABLE t_bf_enum_map (m Map(String, Enum8('a' = 1, 'b' = 2)), INDEX bf mapValues(m) TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_bf_enum_map VALUES ({'k' : 'a'}), ({'k' : 'b'});

SELECT 'Enum map values';
SELECT count() FROM t_bf_enum_map WHERE mapContainsValue(m, toFloat64(2)) SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_bf_enum_map WHERE mapContainsValue(m, toFloat64(2));
SELECT count() FROM t_bf_enum_map WHERE mapContainsValue(m, toUInt128(2));
SELECT count() FROM t_bf_enum_map WHERE m['k'] = toFloat64(2) SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_bf_enum_map WHERE m['k'] = toFloat64(2);
DROP TABLE t_bf_enum_map;
