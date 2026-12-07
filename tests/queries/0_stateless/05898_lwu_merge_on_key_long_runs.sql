-- Random settings limits: force_primary_key_reverse_order=(0, 0)
-- Patch parts applied on read when many rows share a sorting key value (long runs of equal keys).
-- Each patched table is compared with a copy updated by ordinary mutations.

SET enable_lightweight_update = 1;
SET apply_patch_parts = 1;
SET lightweight_delete_mode = 'lightweight_update_force';
SET alter_update_mode = 'heavy';
SET mutations_sync = 2;

DROP TABLE IF EXISTS t_lwu_runs_tuple;
DROP TABLE IF EXISTS ref_lwu_runs_tuple;
DROP TABLE IF EXISTS t_lwu_runs_key;
DROP TABLE IF EXISTS ref_lwu_runs_key;
DROP TABLE IF EXISTS t_lwu_runs_narrowed;
DROP TABLE IF EXISTS ref_lwu_runs_narrowed;

-- Case 1: ORDER BY tuple(), so every block is one run.
CREATE TABLE t_lwu_runs_tuple (id UInt64, a UInt64, b UInt64, s String)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2', apply_patches_on_merge = 0;

CREATE TABLE ref_lwu_runs_tuple (id UInt64, a UInt64, b UInt64, s String) ENGINE = MergeTree ORDER BY tuple();

SYSTEM STOP MERGES t_lwu_runs_tuple;

INSERT INTO t_lwu_runs_tuple SELECT number, number, number * 2, toString(number) FROM numbers(0, 5000);
INSERT INTO t_lwu_runs_tuple SELECT number, number, number * 2, toString(number) FROM numbers(5000, 5000);
INSERT INTO t_lwu_runs_tuple SELECT number, number, number * 2, toString(number) FROM numbers(10000, 5000);
INSERT INTO t_lwu_runs_tuple SELECT number, number, number * 2, toString(number) FROM numbers(15000, 5000);
INSERT INTO ref_lwu_runs_tuple SELECT number, number, number * 2, toString(number) FROM numbers(0, 20000);

UPDATE t_lwu_runs_tuple SET a = a * 3 + 1 WHERE id % 3 = 0;
UPDATE t_lwu_runs_tuple SET b = b + id WHERE 1;
ALTER TABLE ref_lwu_runs_tuple UPDATE a = a * 3 + 1 WHERE id % 3 = 0;
ALTER TABLE ref_lwu_runs_tuple UPDATE b = b + id WHERE 1;

-- A merged data part holds rows of several block numbers; the patches stay unapplied.
SYSTEM START MERGES t_lwu_runs_tuple;
OPTIMIZE TABLE t_lwu_runs_tuple FINAL;
SYSTEM STOP MERGES t_lwu_runs_tuple;

INSERT INTO t_lwu_runs_tuple SELECT number, number, number * 2, toString(number) FROM numbers(20000, 5000);
INSERT INTO ref_lwu_runs_tuple SELECT number, number, number * 2, toString(number) FROM numbers(20000, 5000);

UPDATE t_lwu_runs_tuple SET s = concat(s, '-', toString(a)) WHERE id % 5 = 1;
UPDATE t_lwu_runs_tuple SET a = a + b, b = id WHERE id % 4 = 2;
DELETE FROM t_lwu_runs_tuple WHERE id % 7 = 3;
ALTER TABLE ref_lwu_runs_tuple UPDATE s = concat(s, '-', toString(a)) WHERE id % 5 = 1;
ALTER TABLE ref_lwu_runs_tuple UPDATE a = a + b, b = id WHERE id % 4 = 2;
ALTER TABLE ref_lwu_runs_tuple DELETE WHERE id % 7 = 3;

SELECT count() > 0 FROM system.parts WHERE database = currentDatabase() AND table = 't_lwu_runs_tuple' AND active AND startsWith(name, 'patch');

SELECT 'tuple', count(), sum(a), sum(b), sum(cityHash64(id, a, b, s)) FROM ref_lwu_runs_tuple;
SELECT 'tuple', count(), sum(a), sum(b), sum(cityHash64(id, a, b, s)) FROM t_lwu_runs_tuple;
SELECT 'tuple', count(), sum(a), sum(b), sum(cityHash64(id, a, b, s)) FROM t_lwu_runs_tuple SETTINGS max_block_size = 777;

SELECT 'tuple prewhere id', count(), sum(a), sum(b), sum(cityHash64(id, a, b, s)) FROM ref_lwu_runs_tuple WHERE id % 4 = 1;
SELECT 'tuple prewhere id', count(), sum(a), sum(b), sum(cityHash64(id, a, b, s)) FROM t_lwu_runs_tuple PREWHERE id % 4 = 1 SETTINGS max_block_size = 1000;

SELECT 'tuple prewhere a', count(), sum(a), sum(b), sum(cityHash64(id, a, b, s)) FROM ref_lwu_runs_tuple WHERE a % 2 = 0;
SELECT 'tuple prewhere a', count(), sum(a), sum(b), sum(cityHash64(id, a, b, s)) FROM t_lwu_runs_tuple PREWHERE a % 2 = 0;

-- Case 2: a sorting key with 10 distinct values.
CREATE TABLE t_lwu_runs_key (k UInt64, id UInt64, a UInt64, b UInt64)
ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2', apply_patches_on_merge = 0;

CREATE TABLE ref_lwu_runs_key (k UInt64, id UInt64, a UInt64, b UInt64) ENGINE = MergeTree ORDER BY k;

SYSTEM STOP MERGES t_lwu_runs_key;

INSERT INTO t_lwu_runs_key SELECT number % 10, number, number, number * 2 FROM numbers(0, 5000);
INSERT INTO t_lwu_runs_key SELECT number % 10, number, number, number * 2 FROM numbers(5000, 5000);
INSERT INTO t_lwu_runs_key SELECT number % 10, number, number, number * 2 FROM numbers(10000, 5000);
INSERT INTO t_lwu_runs_key SELECT number % 10, number, number, number * 2 FROM numbers(15000, 5000);
INSERT INTO ref_lwu_runs_key SELECT number % 10, number, number, number * 2 FROM numbers(0, 20000);

UPDATE t_lwu_runs_key SET a = a * 3 + 1 WHERE id % 3 = 0;
UPDATE t_lwu_runs_key SET b = b + id WHERE 1;
UPDATE t_lwu_runs_key SET a = a + b, b = id WHERE id % 4 = 2;
DELETE FROM t_lwu_runs_key WHERE id % 7 = 3;
ALTER TABLE ref_lwu_runs_key UPDATE a = a * 3 + 1 WHERE id % 3 = 0;
ALTER TABLE ref_lwu_runs_key UPDATE b = b + id WHERE 1;
ALTER TABLE ref_lwu_runs_key UPDATE a = a + b, b = id WHERE id % 4 = 2;
ALTER TABLE ref_lwu_runs_key DELETE WHERE id % 7 = 3;

SELECT count() > 0 FROM system.parts WHERE database = currentDatabase() AND table = 't_lwu_runs_key' AND active AND startsWith(name, 'patch');

SELECT 'key', count(), sum(a), sum(b), sum(cityHash64(k, id, a, b)) FROM ref_lwu_runs_key;
SELECT 'key', count(), sum(a), sum(b), sum(cityHash64(k, id, a, b)) FROM t_lwu_runs_key;
SELECT 'key', count(), sum(a), sum(b), sum(cityHash64(k, id, a, b)) FROM t_lwu_runs_key SETTINGS max_block_size = 777;

-- Case 3: the first patch is written under (k, u), so after the key is narrowed to k
-- its rows with equal k are ordered by u, not by (_block_number, _block_offset).
CREATE TABLE t_lwu_runs_narrowed (k UInt64, u UInt64, id UInt64, a UInt64)
ENGINE = MergeTree PRIMARY KEY k ORDER BY (k, u)
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2', apply_patches_on_merge = 0;

CREATE TABLE ref_lwu_runs_narrowed (k UInt64, u UInt64, id UInt64, a UInt64) ENGINE = MergeTree ORDER BY (k, u);

SYSTEM STOP MERGES t_lwu_runs_narrowed;

INSERT INTO t_lwu_runs_narrowed SELECT number % 10, (number * 7919) % 20000, number, number FROM numbers(0, 5000);
INSERT INTO t_lwu_runs_narrowed SELECT number % 10, (number * 7919) % 20000, number, number FROM numbers(5000, 5000);
INSERT INTO t_lwu_runs_narrowed SELECT number % 10, (number * 7919) % 20000, number, number FROM numbers(10000, 5000);
INSERT INTO t_lwu_runs_narrowed SELECT number % 10, (number * 7919) % 20000, number, number FROM numbers(15000, 5000);
INSERT INTO ref_lwu_runs_narrowed SELECT number % 10, (number * 7919) % 20000, number, number FROM numbers(0, 20000);

UPDATE t_lwu_runs_narrowed SET a = a * 3 + 1 WHERE id % 3 = 0;
ALTER TABLE t_lwu_runs_narrowed MODIFY ORDER BY k;
UPDATE t_lwu_runs_narrowed SET a = a + id WHERE id % 4 = 2;
ALTER TABLE ref_lwu_runs_narrowed UPDATE a = a * 3 + 1 WHERE id % 3 = 0;
ALTER TABLE ref_lwu_runs_narrowed UPDATE a = a + id WHERE id % 4 = 2;

SELECT count() > 0 FROM system.parts WHERE database = currentDatabase() AND table = 't_lwu_runs_narrowed' AND active AND startsWith(name, 'patch');

SELECT 'narrowed', count(), sum(a), sum(cityHash64(k, u, id, a)) FROM ref_lwu_runs_narrowed;
SELECT 'narrowed', count(), sum(a), sum(cityHash64(k, u, id, a)) FROM t_lwu_runs_narrowed;
SELECT 'narrowed', count(), sum(a), sum(cityHash64(k, u, id, a)) FROM t_lwu_runs_narrowed SETTINGS max_block_size = 777;

DROP TABLE t_lwu_runs_tuple;
DROP TABLE ref_lwu_runs_tuple;
DROP TABLE t_lwu_runs_key;
DROP TABLE ref_lwu_runs_key;
DROP TABLE t_lwu_runs_narrowed;
DROP TABLE ref_lwu_runs_narrowed;
