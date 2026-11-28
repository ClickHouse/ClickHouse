-- RowBinary input formats read a Bool byte other than 0 and 1 as true, so 1 is stored.

SELECT 'scalar', groupArray(reinterpret(b, 'UInt8')) FROM format(RowBinary, 'b Bool', unhex('0001026100FF'));
SELECT 'RowBinaryWithNames', reinterpret(b, 'UInt8') FROM format(RowBinaryWithNames, 'b Bool', unhex('01016202'));
SELECT 'RowBinaryWithNamesAndTypes', reinterpret(b, 'UInt8') FROM format(RowBinaryWithNamesAndTypes, 'b Bool', unhex('01016204426F6F6C02'));
SELECT 'RowBinaryWithDefaults', reinterpret(b, 'UInt8') FROM format(RowBinaryWithDefaults, 'b Bool', unhex('0002'));

-- Bool nested in other types.
SELECT 'Nullable', reinterpret(assumeNotNull(x), 'UInt8') FROM format(RowBinary, 'x Nullable(Bool)', unhex('0002'));
SELECT 'Array', arrayMap(x -> reinterpret(x, 'UInt8'), a) FROM format(RowBinary, 'a Array(Bool)', unhex('020102'));
SELECT 'Tuple', reinterpret(t.1, 'UInt8'), reinterpret(t.2, 'UInt8') FROM format(RowBinary, 't Tuple(Bool, Bool)', unhex('0102'));
SELECT 'Map', reinterpret(m['k'], 'UInt8') FROM format(RowBinary, 'm Map(String, Bool)', unhex('01016B02'));
SELECT 'LowCardinality', toUInt8(x) FROM format(RowBinary, 'x LowCardinality(Bool)', unhex('02')) SETTINGS allow_suspicious_low_cardinality_types = 1;
SELECT 'Variant', reinterpret(assumeNotNull(v.Bool), 'UInt8') FROM format(RowBinary, 'v Variant(Bool, String)', unhex('0002'));
SELECT 'Dynamic', reinterpret(assumeNotNull(d.Bool), 'UInt8') FROM format(RowBinary, 'd Dynamic', unhex('2D02'));
SELECT 'JSON typed path', reinterpret(j.active, 'UInt8') FROM format(RowBinary, 'j JSON(user_id UInt32, active Bool)', unhex('02066163746976650207757365725F69642A000000'));
SELECT 'SimpleAggregateFunction', reinterpret(b, 'UInt8') FROM format(RowBinary, 'b SimpleAggregateFunction(any, Bool)', unhex('02'));

-- Bool primary key.
DROP TABLE IF EXISTS t_bool_key;
CREATE TABLE t_bool_key (b Bool) ENGINE = MergeTree ORDER BY b SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_bool_key SELECT * FROM format(RowBinary, 'b Bool', unhex('000102'));
SELECT 'key IN (true)', count() FROM t_bool_key WHERE b IN (true) SETTINGS use_skip_indexes = 0;
SELECT 'key IN (true), no primary key', count() FROM t_bool_key WHERE b IN (true) SETTINGS use_skip_indexes = 0, use_primary_key = 0;
SELECT 'key IN (SELECT true)', count() FROM t_bool_key WHERE b IN (SELECT true) SETTINGS use_skip_indexes = 0;
SELECT 'countIf IN (SELECT true)', countIf(b IN (SELECT true)) FROM t_bool_key SETTINGS transform_null_in = 0;
SELECT 'countIf IN (SELECT true), transform_null_in', countIf(b IN (SELECT true)) FROM t_bool_key SETTINGS transform_null_in = 1;
SELECT 'key = true', count() FROM t_bool_key WHERE b = true SETTINGS use_skip_indexes = 0;
DROP TABLE t_bool_key;

-- minmax skip index over Array(Bool).
DROP TABLE IF EXISTS t_bool_array_minmax;
CREATE TABLE t_bool_array_minmax (a Array(Bool), INDEX i a TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_bool_array_minmax SELECT * FROM format(RowBinary, 'a Array(Bool)', unhex('01010102'));
SELECT 'NOT IN (SELECT [true])', count() FROM t_bool_array_minmax WHERE a NOT IN (SELECT [true]);
SELECT 'NOT IN (SELECT [true]), no skip indexes', count() FROM t_bool_array_minmax WHERE a NOT IN (SELECT [true]) SETTINGS use_skip_indexes = 0;
SELECT 'countIf NOT IN (SELECT [true])', countIf(a NOT IN (SELECT [true])) FROM t_bool_array_minmax;
SELECT 'stored arrays', arraySort(groupArray(arrayMap(x -> reinterpret(x, 'UInt8'), a))) FROM t_bool_array_minmax;
DROP TABLE t_bool_array_minmax;

-- Already stored bytes keep their meaning: the primary index reloaded from disk is not normalized.
DROP TABLE IF EXISTS t_bool_key_stored;
CREATE TABLE t_bool_key_stored (b Bool) ENGINE = MergeTree ORDER BY b SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_bool_key_stored SELECT reinterpret(toUInt8(if(number = 0, 1, 2)), 'Bool') FROM numbers(5);
DETACH TABLE t_bool_key_stored;
ATTACH TABLE t_bool_key_stored;
SELECT 'stored bytes', arraySort(groupArray(reinterpret(b, 'UInt8'))) FROM t_bool_key_stored;
SELECT 'stored key > true', count() FROM t_bool_key_stored WHERE b > true SETTINGS use_skip_indexes = 0;
SELECT 'stored key > true, no primary key', count() FROM t_bool_key_stored WHERE b > true SETTINGS use_skip_indexes = 0, use_primary_key = 0;
DROP TABLE t_bool_key_stored;
