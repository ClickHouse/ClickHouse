-- While `MODIFY COLUMN` of a `Map` has not rewritten a part, a key subcolumn (`m.key_k`, and `m['k']` rewritten to it)
-- must read the value of the converted map: a row without the key reads the default of the new value type.

SET enable_lightweight_update = 1;

DROP TABLE IF EXISTS t_wide;
DROP TABLE IF EXISTS t_compact;
DROP TABLE IF EXISTS t_buckets;
DROP TABLE IF EXISTS t_string_to_number;
DROP TABLE IF EXISTS t_key_type;
DROP TABLE IF EXISTS t_old_key_wide;
DROP TABLE IF EXISTS t_old_key_compact;
DROP TABLE IF EXISTS t_old_key_nested;
DROP TABLE IF EXISTS t_tuple;
DROP TABLE IF EXISTS t_array;
DROP TABLE IF EXISTS t_json;
DROP TABLE IF EXISTS t_patch;
DROP TABLE IF EXISTS t_nested_wide;
DROP TABLE IF EXISTS t_nested_compact;
DROP TABLE IF EXISTS t_sibling;
DROP TABLE IF EXISTS t_memory_sibling;
DROP TABLE IF EXISTS t_on_fly;
DROP TABLE IF EXISTS t_memory;
DROP TABLE IF EXISTS t_mutation;

-- Wide and compact parts.

CREATE TABLE t_wide (id UInt64, m Map(String, UInt8)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
CREATE TABLE t_compact (id UInt64, m Map(String, UInt8)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 10000000000, min_rows_for_wide_part = 1000000000;

INSERT INTO t_wide VALUES (1, {}), (2, {'k': 5});
INSERT INTO t_compact VALUES (1, {}), (2, {'k': 5});

SYSTEM STOP MERGES t_wide;
SYSTEM STOP MERGES t_compact;

ALTER TABLE t_wide MODIFY COLUMN m Map(String, String) SETTINGS alter_sync = 0, mutations_sync = 0;
ALTER TABLE t_compact MODIFY COLUMN m Map(String, String) SETTINGS alter_sync = 0, mutations_sync = 0;

SELECT 'wide';
SELECT id, m.key_k FROM t_wide ORDER BY id;
SELECT id, m['k'] FROM t_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id, m['k'] FROM t_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m, m.key_k FROM t_wide ORDER BY id;
SELECT id FROM t_wide WHERE m.key_k = '' ORDER BY id;
SELECT id FROM t_wide PREWHERE m.key_k = '' ORDER BY id;
SELECT id, m.key_k FROM t_wide PREWHERE toString(m) != '' ORDER BY id;
SELECT id FROM t_wide WHERE m.key_k = '' AND id > 0
SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, enable_multiple_prewhere_read_steps = 1;
SELECT count() > 0 FROM (EXPLAIN SELECT id, m.key_k FROM t_wide ORDER BY id LIMIT 1)
WHERE explain ILIKE '%LazilyReadFromMergeTree%'
SETTINGS explain_query_plan_default = 'legacy', query_plan_optimize_lazy_materialization = 1,
    query_plan_max_limit_for_lazy_materialization = 10, parallel_replicas_local_plan = 1, optimize_read_in_order = 0;
SELECT id, m.key_k FROM t_wide ORDER BY id LIMIT 1
SETTINGS explain_query_plan_default = 'legacy', query_plan_optimize_lazy_materialization = 1,
    query_plan_max_limit_for_lazy_materialization = 10, parallel_replicas_local_plan = 1, optimize_read_in_order = 0;

SELECT 'compact';
SELECT id, m.key_k FROM t_compact ORDER BY id;
SELECT id, m['k'] FROM t_compact ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id, m['k'] FROM t_compact ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m, m.key_k FROM t_compact ORDER BY id;
SELECT id FROM t_compact WHERE m.key_k = '' ORDER BY id;
SELECT id FROM t_compact PREWHERE m.key_k = '' ORDER BY id;

-- `with_buckets` lets `optimize_functions_to_subcolumns` rewrite `m['k']` to `m.key_k`.

CREATE TABLE t_buckets (id UInt64, m Map(String, UInt8)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets';
INSERT INTO t_buckets VALUES (1, {}), (2, {'k': 5});
SYSTEM STOP MERGES t_buckets;
ALTER TABLE t_buckets MODIFY COLUMN m Map(String, Nullable(UInt8)) SETTINGS alter_sync = 0, mutations_sync = 0;

SELECT 'with buckets';
SELECT id, m.key_k, m.key_k IS NULL FROM t_buckets ORDER BY id;
SELECT id, m['k'], m['k'] IS NULL FROM t_buckets ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id, m['k'], m['k'] IS NULL FROM t_buckets ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;

-- The default of the old value type cannot be cast to the new one.

CREATE TABLE t_string_to_number (id UInt64, m Map(String, String)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_string_to_number VALUES (1, {}), (2, {'k': '5'});
SYSTEM STOP MERGES t_string_to_number;
ALTER TABLE t_string_to_number MODIFY COLUMN m Map(String, UInt8) SETTINGS alter_sync = 0, mutations_sync = 0;

SELECT 'string to number';
SELECT id, m.key_k FROM t_string_to_number ORDER BY id;
SELECT id, m['k'] FROM t_string_to_number ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id, m['k'] FROM t_string_to_number ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;

-- Only the key type changes.

CREATE TABLE t_key_type (id UInt64, m Map(UInt8, String)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_key_type VALUES (1, {}), (2, {1: 'a'});
SYSTEM STOP MERGES t_key_type;
ALTER TABLE t_key_type MODIFY COLUMN m Map(String, String) SETTINGS alter_sync = 0, mutations_sync = 0;

SELECT 'key type';
SELECT id, m.key_1 FROM t_key_type ORDER BY id;
SELECT id, m['1'] FROM t_key_type ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id, m['1'] FROM t_key_type ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;

-- The old key type cannot hold the key.

CREATE TABLE t_old_key_wide (id UInt64, m Map(UInt8, UInt8)) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
CREATE TABLE t_old_key_compact (id UInt64, m Map(UInt8, UInt8)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 10000000000, min_rows_for_wide_part = 1000000000;
CREATE TABLE t_old_key_nested (id UInt64, n Nested(m Map(UInt8, UInt8), v UInt8)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_old_key_wide VALUES (1, {}), (2, {1: 5}), (3, {});
INSERT INTO t_old_key_compact VALUES (1, {}), (2, {1: 5});
INSERT INTO t_old_key_nested VALUES (1, [{}], [1]), (2, [{1: 5}], [2]);
SYSTEM STOP MERGES t_old_key_wide;
SYSTEM STOP MERGES t_old_key_compact;
SYSTEM STOP MERGES t_old_key_nested;
UPDATE t_old_key_wide SET m = map(7, 9) WHERE id = 3;
ALTER TABLE t_old_key_wide MODIFY COLUMN m Map(String, String) SETTINGS alter_sync = 0, mutations_sync = 0;
ALTER TABLE t_old_key_compact MODIFY COLUMN m Map(String, String) SETTINGS alter_sync = 0, mutations_sync = 0;
ALTER TABLE t_old_key_nested MODIFY COLUMN `n.m` Array(Map(String, String)) SETTINGS alter_sync = 0, mutations_sync = 0;
UPDATE t_old_key_wide SET m = map('x', 'u') WHERE id = 1;

SELECT 'old key type';
SELECT id, m.key_x, m.key_7 FROM t_old_key_wide ORDER BY id;
SELECT id, m['x'], m['7'] FROM t_old_key_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id FROM t_old_key_wide WHERE m.key_x = '' ORDER BY id;
SELECT id, m.key_x FROM t_old_key_compact ORDER BY id;
SELECT id, n.m.key_x FROM t_old_key_nested ORDER BY id;

-- A `Map` inside a `Tuple`, an `Array` and a `JSON` path.

CREATE TABLE t_tuple (id UInt64, t Tuple(m Map(String, UInt8))) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
CREATE TABLE t_array (id UInt64, a Array(Map(String, UInt8))) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
CREATE TABLE t_json (id UInt64, j JSON(m Map(String, UInt8))) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_tuple VALUES (1, tuple(map())), (2, tuple(map('k', 5)));
INSERT INTO t_array VALUES (1, [{}]), (2, [{'k': 5}]);
INSERT INTO t_json VALUES (1, '{"m": {}}'), (2, '{"m": {"k": 5}}');

SYSTEM STOP MERGES t_tuple;
SYSTEM STOP MERGES t_array;
SYSTEM STOP MERGES t_json;

ALTER TABLE t_tuple MODIFY COLUMN t Tuple(m Map(String, String)) SETTINGS alter_sync = 0, mutations_sync = 0;
ALTER TABLE t_array MODIFY COLUMN a Array(Map(String, String)) SETTINGS alter_sync = 0, mutations_sync = 0;
ALTER TABLE t_json MODIFY COLUMN j JSON(m Map(String, String)) SETTINGS alter_sync = 0, mutations_sync = 0;

SELECT 'tuple';
SELECT id, t.m.key_k FROM t_tuple ORDER BY id;
SELECT id, t.m['k'] FROM t_tuple ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id, t.m['k'] FROM t_tuple ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;

SELECT 'array';
SELECT id, a.key_k FROM t_array ORDER BY id;
SELECT id, arrayMap(x -> x['k'], a) FROM t_array ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

SELECT 'json';
SELECT id, j.m.key_k FROM t_json ORDER BY id;
SELECT id, j.m['k'] FROM t_json ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id, j.m['k'] FROM t_json ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;

-- Lightweight updates before and after the ALTER.

CREATE TABLE t_patch (id UInt64, m Map(String, UInt8)) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_patch VALUES (1, {}), (2, {'k': 5}), (3, {'k': 6}), (4, {});
SYSTEM STOP MERGES t_patch;
UPDATE t_patch SET m = map('j', 1) WHERE id = 3;
ALTER TABLE t_patch MODIFY COLUMN m Map(String, String) SETTINGS alter_sync = 0, mutations_sync = 0;
UPDATE t_patch SET m = map('k', 'x') WHERE id = 4;

SELECT 'patches';
SELECT id, m, m.key_k FROM t_patch ORDER BY id;
SELECT id, m.key_k FROM t_patch ORDER BY id;
SELECT id, m['k'] FROM t_patch ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id, m['k'] FROM t_patch ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;

-- A `Map` member of a `Nested` column, updated before the ALTER.

CREATE TABLE t_nested_wide (id UInt64, n Nested(m Map(String, UInt8), v UInt8)) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
CREATE TABLE t_nested_compact (id UInt64, n Nested(m Map(String, UInt8), v UInt8)) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1,
    min_bytes_for_wide_part = 10000000000, min_rows_for_wide_part = 1000000000;
INSERT INTO t_nested_wide VALUES (1, [{}], [1]), (2, [{'k': 5}], [2]), (3, [{'k': 6}], [3]);
INSERT INTO t_nested_compact VALUES (1, [{}], [1]), (2, [{'k': 5}], [2]), (3, [{'k': 6}], [3]);
SYSTEM STOP MERGES t_nested_wide;
SYSTEM STOP MERGES t_nested_compact;
UPDATE t_nested_wide SET `n.m` = [map('k', 9)] WHERE id = 3;
UPDATE t_nested_compact SET `n.m` = [map('k', 9)] WHERE id = 3;
ALTER TABLE t_nested_wide MODIFY COLUMN `n.m` Array(Map(String, String)) SETTINGS alter_sync = 0, mutations_sync = 0;
ALTER TABLE t_nested_compact MODIFY COLUMN `n.m` Array(Map(String, String)) SETTINGS alter_sync = 0, mutations_sync = 0;

SELECT 'nested';
SELECT id, n.m.key_k FROM t_nested_wide ORDER BY id;
SELECT id, n.m, n.m.key_k, n.v FROM t_nested_wide ORDER BY id;
SELECT id FROM t_nested_wide WHERE n.m.key_k = ['9'] ORDER BY id;
SELECT id, n.m.key_k FROM t_nested_compact ORDER BY id;
SELECT id FROM t_nested_compact WHERE n.m.key_k = ['9'] ORDER BY id;

-- Only another element of the column changes, and its conversion cannot finish: the unchanged `Map` is read as stored.

CREATE TABLE t_sibling (id UInt64, t Tuple(m Map(String, UInt8), s String)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_sibling VALUES (1, (map(), 'abc')), (2, (map('k', 5), '7'));
SYSTEM STOP MERGES t_sibling;
ALTER TABLE t_sibling MODIFY COLUMN t Tuple(m Map(String, UInt8), s UInt8) SETTINGS alter_sync = 0, mutations_sync = 0;

CREATE TABLE t_memory_sibling (id UInt64, t Tuple(m Map(String, UInt8), s String)) ENGINE = Memory;
INSERT INTO t_memory_sibling VALUES (1, (map(), 'abc')), (2, (map('k', 5), '7'));
ALTER TABLE t_memory_sibling MODIFY COLUMN t Tuple(m Map(String, UInt8), s UInt8);

SELECT 'sibling';
SELECT id, t.m.key_k FROM t_sibling ORDER BY id;
SELECT id, t.m['k'] FROM t_sibling ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id, t.m.key_k FROM t_memory_sibling ORDER BY id;

-- A pending UPDATE of another column applied on the fly.

CREATE TABLE t_on_fly (id UInt64, m Map(String, UInt8), y UInt64 DEFAULT 0) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_on_fly (id, m) VALUES (1, {}), (2, {'k': 5});
SYSTEM STOP MERGES t_on_fly;
ALTER TABLE t_on_fly MODIFY COLUMN m Map(String, String) SETTINGS alter_sync = 0, mutations_sync = 0;
ALTER TABLE t_on_fly UPDATE y = id WHERE 1 SETTINGS mutations_sync = 0;

SELECT 'on the fly';
SELECT id, y, m.key_k FROM t_on_fly ORDER BY id SETTINGS apply_mutations_on_fly = 1;

-- `MODIFY COLUMN` of a `Memory` table changes only the metadata.

CREATE TABLE t_memory (id UInt64, m Map(String, UInt8)) ENGINE = Memory;
INSERT INTO t_memory VALUES (1, {}), (2, {'k': 5});
ALTER TABLE t_memory MODIFY COLUMN m Map(String, String);

SELECT 'memory';
SELECT id, m.key_k FROM t_memory ORDER BY id;
SELECT id, m['k'] FROM t_memory ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

-- A mutation that reads the subcolumn before the conversion has rewritten the part, and the rewritten part.

CREATE TABLE t_mutation (id UInt64, m Map(String, UInt8), y UInt64 DEFAULT 0) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_mutation (id, m) VALUES (1, {}), (2, {'k': 5});
SYSTEM STOP MERGES t_mutation;
ALTER TABLE t_mutation MODIFY COLUMN m Map(String, String) SETTINGS alter_sync = 0, mutations_sync = 0;
ALTER TABLE t_mutation UPDATE y = length(m.key_k) WHERE 1 SETTINGS mutations_sync = 0;
SYSTEM START MERGES t_mutation;
ALTER TABLE t_mutation UPDATE y = y WHERE 1 SETTINGS mutations_sync = 2;

SELECT 'mutation';
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_mutation' AND NOT is_done;
SELECT id, y, m.key_k FROM t_mutation ORDER BY id;

SYSTEM START MERGES t_wide;
ALTER TABLE t_wide DELETE WHERE id = 0 SETTINGS mutations_sync = 2;

SELECT 'wide, rewritten';
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_wide' AND NOT is_done;
SELECT id, m.key_k FROM t_wide ORDER BY id;

DROP TABLE t_wide;
DROP TABLE t_compact;
DROP TABLE t_buckets;
DROP TABLE t_string_to_number;
DROP TABLE t_key_type;
DROP TABLE t_old_key_wide;
DROP TABLE t_old_key_compact;
DROP TABLE t_old_key_nested;
DROP TABLE t_tuple;
DROP TABLE t_array;
DROP TABLE t_json;
DROP TABLE t_patch;
DROP TABLE t_nested_wide;
DROP TABLE t_nested_compact;
DROP TABLE t_sibling;
DROP TABLE t_memory_sibling;
DROP TABLE t_on_fly;
DROP TABLE t_memory;
DROP TABLE t_mutation;
