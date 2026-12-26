-- a subcolumn of a column changed by a mutation is taken from the changed column, issue 140126

DROP TABLE IF EXISTS t_on_fly;
DROP TABLE IF EXISTS t_commands_on_fly;
DROP TABLE IF EXISTS t_commands;
DROP TABLE IF EXISTS t_patch;

CREATE TABLE t_on_fly (id UInt64, m Map(String, String), arr Array(UInt8), n Nullable(UInt8), tup Tuple(a UInt8, b String), js JSON)
ENGINE = MergeTree ORDER BY id;

SYSTEM STOP MERGES t_on_fly;
INSERT INTO t_on_fly VALUES (1, {'a':'x'}, [1, 2, 3], 5, (7, 'q'), '{"a":1}');
ALTER TABLE t_on_fly UPDATE m = map('c', 'z'), arr = [], n = NULL, tup = (9, 'w'), js = '{"b":2}' WHERE id = 1 SETTINGS mutations_sync = 0;

SELECT 'on fly';
SELECT m.keys, m.values, arr.size0, n.null, tup.a, js.a, js.b FROM t_on_fly SETTINGS apply_mutations_on_fly = 1;
SELECT mapKeys(m), length(arr), n IS NULL, mapContainsKey(m, 'a') FROM t_on_fly SETTINGS apply_mutations_on_fly = 1;
SELECT count() FROM t_on_fly WHERE arr.size0 = 3 SETTINGS apply_mutations_on_fly = 1;
SELECT count() FROM t_on_fly PREWHERE mapContainsKey(m, 'a') SETTINGS apply_mutations_on_fly = 1;

CREATE TABLE t_commands_on_fly (id UInt64, arr Array(UInt8), n UInt64) ENGINE = MergeTree ORDER BY id;

SYSTEM STOP MERGES t_commands_on_fly;
INSERT INTO t_commands_on_fly VALUES (1, [1, 2, 3], 0);
ALTER TABLE t_commands_on_fly UPDATE arr = [] WHERE 1, UPDATE n = arr.size0 + 100 WHERE 1, DELETE WHERE arr.size0 = 3 SETTINGS mutations_sync = 0;

SELECT 'several commands on fly';
SELECT n, arr FROM t_commands_on_fly SETTINGS apply_mutations_on_fly = 1;

CREATE TABLE t_commands (id UInt64, arr Array(UInt8), n UInt64) ENGINE = MergeTree ORDER BY id;

INSERT INTO t_commands VALUES (1, [1, 2, 3], 0);
ALTER TABLE t_commands UPDATE arr = [] WHERE 1, UPDATE n = arr.size0 + 100 WHERE 1, DELETE WHERE arr.size0 = 3 SETTINGS mutations_sync = 2;

SELECT 'several commands';
SELECT n, arr FROM t_commands;

CREATE TABLE t_patch (id UInt64, arr Array(UInt8)) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

SYSTEM STOP MERGES t_patch;
INSERT INTO t_patch VALUES (1, [1, 2, 3]);
ALTER TABLE t_patch UPDATE arr = [1, 2] WHERE 1 SETTINGS mutations_sync = 0;
UPDATE t_patch SET arr = [1] WHERE id = 1 SETTINGS enable_lightweight_update = 1;

SELECT 'patch part after the mutation';
SELECT arr, arr.size0 FROM t_patch SETTINGS apply_mutations_on_fly = 1;

CREATE TABLE t_dotted (`a.b` Tuple(c UInt64), a JSON) ENGINE = MergeTree ORDER BY tuple();

SYSTEM STOP MERGES t_dotted;
INSERT INTO t_dotted VALUES ((42), '{"b" : {"c" : 8}}');
ALTER TABLE t_dotted UPDATE a = '{"b" : {"c" : 7}}' WHERE 1 SETTINGS mutations_sync = 0;

SELECT 'column name with a dot';
SELECT a, `a.b.c` FROM t_dotted SETTINGS apply_mutations_on_fly = 1;

CREATE TABLE t_materialized (id UInt64, x UInt8, arr Array(UInt8) MATERIALIZED range(x)) ENGINE = MergeTree ORDER BY id;

SYSTEM STOP MERGES t_materialized;
INSERT INTO t_materialized VALUES (1, 3);
ALTER TABLE t_materialized UPDATE x = 1 WHERE 1 SETTINGS mutations_sync = 0;

SELECT 'materialized column';
SELECT arr, arr.size0 FROM t_materialized SETTINGS apply_mutations_on_fly = 1;

SET enable_quantized_codec = 1;
CREATE TABLE t_quantized (id UInt32, vec Array(Float32) CODEC(Quantized('product', 8, 4, 2))) ENGINE = MergeTree ORDER BY id;

SYSTEM STOP MERGES t_quantized;
INSERT INTO t_quantized SELECT number, arrayMap(j -> toFloat32((number * 7 + j) % 13), range(8)) FROM numbers(32);
ALTER TABLE t_quantized DELETE WHERE id = 31 SETTINGS mutations_sync = 0;

SELECT 'subcolumn that only the part has';
SELECT count() FROM t_quantized WHERE NOT ignore(vec.quantized) SETTINGS apply_mutations_on_fly = 1;

DROP TABLE t_on_fly;
DROP TABLE t_commands_on_fly;
DROP TABLE t_commands;
DROP TABLE t_patch;
DROP TABLE t_dotted;
DROP TABLE t_materialized;
DROP TABLE t_quantized;
