-- A constant whose type differs from a JSON key gives either the bound of the cast constant or no bound:
-- the min-max index and the partition pruning neither fail nor lose rows.

SET use_statistics_for_part_pruning = 0, materialize_statistics_on_insert = 0;

-- A constant that does not fit the common type gives no bound: the query neither fails nor loses rows.
CREATE TABLE c_decimal (id UInt64, j Tuple(JSON, Decimal64(18)), INDEX i j TYPE minmax GRANULARITY 1) ENGINE = MergeTree PARTITION BY length(toString(j)) ORDER BY id
SETTINGS index_granularity = 1, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, allow_minmax_index_for_json = 1;
INSERT INTO c_decimal SELECT 1, tuple('{"a": false}'::JSON, toDecimal64(0, 18));
SELECT 'decimal overflow no pruning', count() FROM c_decimal WHERE j < tuple('{"a": false}'::JSON, toDecimal64(1000000000, 0)) SETTINGS use_partition_pruning = 0, use_skip_indexes = 0;
SELECT 'decimal overflow skip index', count() FROM c_decimal WHERE j < tuple('{"a": false}'::JSON, toDecimal64(1000000000, 0)) SETTINGS use_partition_pruning = 0;
SELECT 'decimal overflow partition', count() FROM c_decimal WHERE j < tuple('{"a": false}'::JSON, toDecimal64(1000000000, 0)) SETTINGS use_skip_indexes = 0;
SELECT 'decimal fits', count() FROM c_decimal WHERE j < tuple('{"a": false}'::JSON(a Bool), toDecimal64(1, 0));
SELECT 'decimal fits prunes', count() > 0 FROM (EXPLAIN indexes = 1, actions = 0 SELECT id FROM c_decimal WHERE j > tuple('{"a": false}'::JSON, toDecimal64(1, 0))) WHERE explain LIKE '%Parts: 0/1%';

-- The cast to DateTime64(9) saturates to the stored value.
CREATE TABLE c_datetime (id UInt64, j Tuple(JSON, DateTime64(9, 'UTC')), INDEX i j TYPE minmax GRANULARITY 1) ENGINE = MergeTree PARTITION BY length(toString(j)) ORDER BY id
SETTINGS index_granularity = 1, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, allow_minmax_index_for_json = 1;
INSERT INTO c_datetime SELECT 1, tuple('{"a": false}'::JSON, toDateTime64('2262-04-11 23:47:16.854775807', 9, 'UTC'));
SELECT 'datetime saturation no pruning', count() FROM c_datetime WHERE j < tuple('{"a": false}'::JSON, toDateTime64('2290-01-01 00:00:00', 0, 'UTC')) SETTINGS use_partition_pruning = 0, use_skip_indexes = 0;
SELECT 'datetime saturation skip index', count() FROM c_datetime WHERE j < tuple('{"a": false}'::JSON, toDateTime64('2290-01-01 00:00:00', 0, 'UTC')) SETTINGS use_partition_pruning = 0;
SELECT 'datetime saturation partition', count() FROM c_datetime WHERE j < tuple('{"a": false}'::JSON, toDateTime64('2290-01-01 00:00:00', 0, 'UTC')) SETTINGS use_skip_indexes = 0;

-- A tuple comparison pads the `FixedString` element with zero bytes, while the cast to `String` drops them.
CREATE TABLE c_fixed_string (id UInt64, j Tuple(JSON, String), INDEX i j TYPE minmax GRANULARITY 1) ENGINE = MergeTree PARTITION BY (id, length(toString(j))) ORDER BY id
SETTINGS index_granularity = 1, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, allow_minmax_index_for_json = 1;
INSERT INTO c_fixed_string SELECT 1, tuple('{"a": false}'::JSON, 'ab\0\0');
INSERT INTO c_fixed_string SELECT 2, tuple('{"a": false}'::JSON, 'ab');
SELECT 'fixed string no pruning', count(), sum(id) FROM c_fixed_string WHERE j = tuple('{"a": false}'::JSON, toFixedString('ab', 4)) SETTINGS use_partition_pruning = 0, use_skip_indexes = 0;
SELECT 'fixed string skip index', count(), sum(id) FROM c_fixed_string WHERE j = tuple('{"a": false}'::JSON, toFixedString('ab', 4)) SETTINGS use_partition_pruning = 0;
SELECT 'fixed string partition', count(), sum(id) FROM c_fixed_string WHERE j = tuple('{"a": false}'::JSON, toFixedString('ab', 4)) SETTINGS use_skip_indexes = 0;
SELECT 'fixed string typed constant', count(), sum(id) FROM c_fixed_string WHERE j >= tuple('{"a": false}'::JSON(a Bool), toFixedString('ab', 4));
SELECT 'string prunes', count() > 0 FROM (EXPLAIN indexes = 1, actions = 0 SELECT id FROM c_fixed_string WHERE j = tuple('{"a": false}'::JSON, 'ab')) WHERE explain LIKE '%Parts: 1/2%';
CREATE TABLE c_nested_tuple (id UInt64, j Tuple(JSON, Tuple(String, UInt8)), INDEX i j TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 1, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, allow_minmax_index_for_json = 1;
INSERT INTO c_nested_tuple SELECT 1, tuple('{"a": false}'::JSON, tuple('ab\0\0', 1));
SELECT 'fixed string nested tuple', count(), sum(id) FROM c_nested_tuple WHERE j = tuple('{"a": false}'::JSON, tuple(toFixedString('ab', 4), 1));

-- A cast that changes the constant gives no bound. `UInt8` 2 becomes the `Bool` true.
CREATE TABLE c_bool (id UInt64, j Tuple(JSON, Bool), INDEX i j TYPE minmax GRANULARITY 1) ENGINE = MergeTree PARTITION BY length(toString(j)) ORDER BY id
SETTINGS index_granularity = 1, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, allow_minmax_index_for_json = 1;
INSERT INTO c_bool SELECT 1, tuple('{"a": false}'::JSON, true);
SELECT 'lossy bool no pruning', count() FROM c_bool WHERE j != tuple('{"a": false}'::JSON(a Bool), 2::UInt8) SETTINGS use_partition_pruning = 0, use_skip_indexes = 0;
SELECT 'lossy bool skip index', count() FROM c_bool WHERE j != tuple('{"a": false}'::JSON(a Bool), 2::UInt8) SETTINGS use_partition_pruning = 0;
SELECT 'lossy bool partition', count() FROM c_bool WHERE j != tuple('{"a": false}'::JSON(a Bool), 2::UInt8) SETTINGS use_skip_indexes = 0;
SELECT 'exact bool prunes', count() > 0 FROM (EXPLAIN indexes = 1, actions = 0 SELECT id FROM c_bool WHERE j != tuple('{"a": false}'::JSON, 1::UInt8)) WHERE explain LIKE '%Parts: 0/1%';
CREATE TABLE c_bool_nested (id UInt64, j Tuple(JSON, Tuple(Bool, UInt8)), INDEX i j TYPE minmax GRANULARITY 1) ENGINE = MergeTree PARTITION BY length(toString(j)) ORDER BY id
SETTINGS index_granularity = 1, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, allow_minmax_index_for_json = 1;
INSERT INTO c_bool_nested SELECT 1, tuple('{"a": false}'::JSON, tuple(true, 1));
SELECT 'lossy bool nested skip index', count() FROM c_bool_nested WHERE j != tuple('{"a": false}'::JSON(a Bool), tuple(2::UInt8, 1::UInt8)) SETTINGS use_partition_pruning = 0;
SELECT 'lossy bool nested partition', count() FROM c_bool_nested WHERE j != tuple('{"a": false}'::JSON(a Bool), tuple(2::UInt8, 1::UInt8)) SETTINGS use_skip_indexes = 0;
CREATE TABLE c_bool_path (id UInt64, j JSON(a Nullable(Bool)), INDEX i j TYPE minmax GRANULARITY 1) ENGINE = MergeTree PARTITION BY length(toString(j)) ORDER BY id
SETTINGS index_granularity = 1, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, allow_minmax_index_for_json = 1;
INSERT INTO c_bool_path SELECT 1, '{"a": true}'::JSON(a Nullable(Bool));
SELECT 'lossy bool typed path skip index', count() FROM c_bool_path WHERE '{"a": 2}'::JSON(a UInt8) != j SETTINGS use_partition_pruning = 0;
SELECT 'lossy bool typed path partition', count() FROM c_bool_path WHERE '{"a": 2}'::JSON(a UInt8) != j SETTINGS use_skip_indexes = 0;

-- A dynamic path orders an `Int64` after a `Bool`, by the type name, while their `Field`s sort the other way.
CREATE TABLE c_order (id UInt64, j JSON, INDEX i j TYPE minmax GRANULARITY 1) ENGINE = MergeTree PARTITION BY length(toString(j)) ORDER BY id
SETTINGS index_granularity = 1, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, allow_minmax_index_for_json = 1;
INSERT INTO c_order SELECT 1, '{"a": 1}'::JSON;
SELECT 'order of types no pruning', count() FROM c_order WHERE j > '{"a": true}'::JSON(a Bool) SETTINGS use_partition_pruning = 0, use_skip_indexes = 0;
SELECT 'order of types skip index', count() FROM c_order WHERE j > '{"a": true}'::JSON(a Bool) SETTINGS use_partition_pruning = 0;
SELECT 'order of types partition', count() FROM c_order WHERE j > '{"a": true}'::JSON(a Bool) SETTINGS use_skip_indexes = 0;

-- For the same reason, the bounds of a granule with both types are inverted as `Field`s.
CREATE TABLE c_mixed (id UInt64, j JSON, INDEX i j TYPE minmax GRANULARITY 1) ENGINE = MergeTree PARTITION BY length(toString(j)) > 0 ORDER BY id
SETTINGS index_granularity = 2, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, allow_minmax_index_for_json = 1;
INSERT INTO c_mixed VALUES (1, '{"a": false}'), (2, '{"a": 1}');
SELECT 'mixed types no pruning', count() FROM c_mixed WHERE j != '{"a": false}'::JSON(a Bool) SETTINGS use_partition_pruning = 0, use_skip_indexes = 0;
SELECT 'mixed types skip index', count() FROM c_mixed WHERE j != '{"a": false}'::JSON(a Bool) SETTINGS use_partition_pruning = 0;
SELECT 'mixed types partition', count() FROM c_mixed WHERE j != '{"a": false}'::JSON(a Bool) SETTINGS use_skip_indexes = 0;

-- The argument of indexHint is never evaluated, so only the index analysis can fail here.
CREATE TABLE c_path (id UInt64, j JSON(d Decimal64(18)), INDEX i j TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 1, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, allow_minmax_index_for_json = 1;
INSERT INTO c_path SELECT 1, '{"d": 0}'::JSON(d Decimal64(18));
SELECT 'typed path overflow', count() FROM c_path WHERE indexHint(j < '{"d": 1000000000}'::JSON(d Decimal64(0)));

DROP TABLE c_decimal, c_datetime, c_fixed_string, c_nested_tuple, c_bool, c_bool_nested, c_bool_path, c_order, c_mixed, c_path;
