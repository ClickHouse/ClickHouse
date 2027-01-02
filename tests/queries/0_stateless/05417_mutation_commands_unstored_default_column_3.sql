-- A mutation with several commands on a column added by ADD COLUMN ... DEFAULT, which the part does not store,
-- gives the same result as running the commands one by one.

SET mutations_sync = 2;

-- In the expression of an alias, a name of another alias refers to that alias, and the name of the alias itself to the column.
DROP TABLE IF EXISTS t_alias_recursive;
CREATE TABLE t_alias_recursive (id Int64, x Int64, z Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_alias_recursive SELECT number, number, number FROM numbers(3);
ALTER TABLE t_alias_recursive ADD COLUMN a Int64 DEFAULT (z + 1 AS x) + (x + 1 AS z);
ALTER TABLE t_alias_recursive UPDATE z = 100 WHERE id = 1, DELETE WHERE a IN (6, 8);
SELECT 'alias_recursive', id, z, a FROM t_alias_recursive ORDER BY id;
DROP TABLE t_alias_recursive;

-- In a lambda, an alias `t` of the lambda hides the column `t.p`.
DROP TABLE IF EXISTS t_alias_prefix_in_lambda;
CREATE TABLE t_alias_prefix_in_lambda (id Int64, x Int64, arr Array(Int64), `t.p` Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_alias_prefix_in_lambda SELECT number, number, [number], number FROM numbers(3);
ALTER TABLE t_alias_prefix_in_lambda ADD COLUMN a Int64
    DEFAULT arrayMap(v -> tupleElement((CAST(tuple(x), 'Tuple(p Int64)') AS t), 1) + t.p + v, arr)[1];
ALTER TABLE t_alias_prefix_in_lambda UPDATE a = -1 WHERE id = 1, UPDATE `t.p` = 100 WHERE 1, MATERIALIZE COLUMN a;
SELECT 'alias_prefix_in_lambda', id, `t.p`, a FROM t_alias_prefix_in_lambda ORDER BY id;
DROP TABLE t_alias_prefix_in_lambda;

-- A DEFAULT with an alias that reads a dropped table does not fail a mutation that does not read the column.
DROP TABLE IF EXISTS t_dropped_input;
DROP TABLE IF EXISTS t_dropped_set;
CREATE TABLE t_dropped_set (k Int64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_dropped_input (id Int64, x Int64, y Int64) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_dropped_input SELECT number, number, 0 FROM numbers(3);
ALTER TABLE t_dropped_input ADD COLUMN a UInt8 DEFAULT (x AS v) IN t_dropped_set;
ALTER TABLE t_dropped_input ADD COLUMN b Int64 DEFAULT x * 10;
DROP TABLE t_dropped_set SETTINGS check_table_dependencies = 0;
ALTER TABLE t_dropped_input UPDATE x = 100 WHERE id = 1, UPDATE y = b WHERE 1;
SELECT 'dropped_input', id, x, y FROM t_dropped_input ORDER BY id;
DROP TABLE t_dropped_input;

-- MATERIALIZE COLUMN after an UPDATE of the column that matches no row and an UPDATE of an input recomputes the column.
DROP TABLE IF EXISTS t_no_match;
CREATE TABLE t_no_match (id Int64, x Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_no_match SELECT number, number FROM numbers(4);
ALTER TABLE t_no_match ADD COLUMN a Int64 DEFAULT x * 10;
ALTER TABLE t_no_match UPDATE a = -1 WHERE id = 100, UPDATE x = 100 WHERE id = 3, MATERIALIZE COLUMN a;
SELECT 'no_match', id, x, a FROM t_no_match ORDER BY id;
DROP TABLE t_no_match;

-- The DEFAULT reads a stored MATERIALIZED column that reads an EPHEMERAL one, which an UPDATE of its other input does not recompute.
DROP TABLE IF EXISTS t_ephemeral;
CREATE TABLE t_ephemeral (id Int64, x Int64, e Int64 EPHEMERAL 1, m Int64 MATERIALIZED x + e) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_ephemeral (id, x) SELECT number, number FROM numbers(3);
ALTER TABLE t_ephemeral ADD COLUMN d Int64 DEFAULT m * 10;
ALTER TABLE t_ephemeral UPDATE d = -1 WHERE id = 1, UPDATE x = 100 WHERE id = 2, MATERIALIZE COLUMN d SETTINGS send_logs_level = 'error';
SELECT 'ephemeral', id, x, m, d FROM t_ephemeral ORDER BY id;
DROP TABLE t_ephemeral;

-- The DEFAULT reads a stored MATERIALIZED column that an UPDATE of its input recomputes.
DROP TABLE IF EXISTS t_materialized_input;
CREATE TABLE t_materialized_input (id Int64, x Int64, m Int64 MATERIALIZED x + 1) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_materialized_input (id, x) SELECT number, number FROM numbers(3);
ALTER TABLE t_materialized_input ADD COLUMN d Int64 DEFAULT m * 10;
ALTER TABLE t_materialized_input UPDATE d = -1 WHERE id = 100, UPDATE x = 100 WHERE id = 2, MATERIALIZE COLUMN d;
SELECT 'materialized_input', id, x, m, d FROM t_materialized_input ORDER BY id;
DROP TABLE t_materialized_input;

-- MATERIALIZE COLUMN of an unstored input stores it, so an UPDATE of the input's own input does not change what the DEFAULT reads.
DROP TABLE IF EXISTS t_barrier;
CREATE TABLE t_barrier (id Int64, x Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_barrier SELECT number, number FROM numbers(3);
ALTER TABLE t_barrier ADD COLUMN b Int64 DEFAULT x + 1;
ALTER TABLE t_barrier ADD COLUMN d Int64 DEFAULT b * 10;
ALTER TABLE t_barrier UPDATE d = -1 WHERE id = 1, MATERIALIZE COLUMN b, UPDATE x = 100 WHERE id = 2, MATERIALIZE COLUMN d;
SELECT 'barrier', id, x, b, d FROM t_barrier ORDER BY id;
DROP TABLE t_barrier;

-- Same with MATERIALIZE COLUMN of the input before the UPDATE of the column.
DROP TABLE IF EXISTS t_barrier_first;
CREATE TABLE t_barrier_first (id Int64, x Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_barrier_first SELECT number, number FROM numbers(3);
ALTER TABLE t_barrier_first ADD COLUMN b Int64 DEFAULT x + 1;
ALTER TABLE t_barrier_first ADD COLUMN d Int64 DEFAULT b * 10;
ALTER TABLE t_barrier_first MATERIALIZE COLUMN b, UPDATE d = -1 WHERE id = 1, UPDATE x = 100 WHERE id = 2, MATERIALIZE COLUMN d;
SELECT 'barrier_first', id, x, b, d FROM t_barrier_first ORDER BY id;
DROP TABLE t_barrier_first;

-- Same with an unstored MATERIALIZED input.
DROP TABLE IF EXISTS t_materialized_barrier;
CREATE TABLE t_materialized_barrier (id Int64, x Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_materialized_barrier SELECT number, number FROM numbers(3);
ALTER TABLE t_materialized_barrier ADD COLUMN c Int64 MATERIALIZED x + 1;
ALTER TABLE t_materialized_barrier ADD COLUMN d Int64 DEFAULT c * 10;
ALTER TABLE t_materialized_barrier UPDATE d = -1 WHERE id = 1, MATERIALIZE COLUMN c, MATERIALIZE COLUMN d;
SELECT 'materialized_barrier', id, x, c, d FROM t_materialized_barrier ORDER BY id;
DROP TABLE t_materialized_barrier;

-- An UPDATE of an unstored input stores it, so an UPDATE of the input's own input does not change what the DEFAULT reads.
DROP TABLE IF EXISTS t_update_barrier;
CREATE TABLE t_update_barrier (id Int64, x Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_update_barrier SELECT number, number FROM numbers(3);
ALTER TABLE t_update_barrier ADD COLUMN b Int64 DEFAULT x + 1;
ALTER TABLE t_update_barrier ADD COLUMN d Int64 DEFAULT b * 10;
ALTER TABLE t_update_barrier UPDATE b = 100 WHERE id = 1, UPDATE d = -1 WHERE id = 1, UPDATE x = 200 WHERE 1, MATERIALIZE COLUMN d;
SELECT 'update_barrier', id, x, b, d FROM t_update_barrier ORDER BY id;
DROP TABLE t_update_barrier;

-- Queued mutations applied in one task.
DROP TABLE IF EXISTS t_queued;
CREATE TABLE t_queued (id Int64, x Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_queued SELECT number, number FROM numbers(3);
ALTER TABLE t_queued ADD COLUMN d Int64 DEFAULT x * 10;
SYSTEM STOP MERGES t_queued;
ALTER TABLE t_queued UPDATE d = -1 WHERE id = 1 SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_queued MATERIALIZE COLUMN d SETTINGS mutations_sync = 0, alter_sync = 0;
SYSTEM START MERGES t_queued;
ALTER TABLE t_queued DELETE WHERE 0;
SELECT 'queued', id, x, d FROM t_queued ORDER BY id;
DROP TABLE t_queued;

-- A column named like a subcolumn of another column (`s.size0` next to the `Array` column `s`) that the part does not store.
DROP TABLE IF EXISTS t_shadowed;
CREATE TABLE t_shadowed (id Int64, x Int64, y Int64, s Array(Int64), `s.size0` UInt64 DEFAULT x * 10, a Int64 DEFAULT `s.size0` + 1)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadowed (id, x, y, s) VALUES (1, 2, 0, [7]), (2, 3, 0, [8, 9]);
ALTER TABLE t_shadowed CLEAR COLUMN `s.size0`;
ALTER TABLE t_shadowed CLEAR COLUMN a;
ALTER TABLE t_shadowed UPDATE a = -1 WHERE id = 99, UPDATE x = 100 WHERE id = 1, UPDATE y = `s.size0` WHERE 1, MATERIALIZE COLUMN a;
SELECT 'shadowed', id, x, y, a FROM t_shadowed ORDER BY id;
DROP TABLE t_shadowed;

-- The preprocessor of a text index applies to hasToken in the commands, not in the DEFAULT.
DROP TABLE IF EXISTS t_text_index;
CREATE TABLE t_text_index (id Int64, x Int64, y Int64, s String, INDEX i s TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(s)))
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_text_index VALUES (1, 0, 0, 'Foo bar'), (2, 0, 0, 'foo bar'), (3, 0, 0, 'baz');
ALTER TABLE t_text_index ADD COLUMN a Int64 DEFAULT hasToken(s, 'foo') + x;
ALTER TABLE t_text_index UPDATE x = 1 WHERE 1, DELETE WHERE a = 1 AND s = 'baz', UPDATE y = 10 + a WHERE hasToken(s, 'foo');
SELECT 'text_index', id, x, y, a FROM t_text_index ORDER BY id;
DROP TABLE t_text_index;

-- A stored column is not recomputed.
DROP TABLE IF EXISTS t_stored;
CREATE TABLE t_stored (id Int64, x Int64, y Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_stored SELECT number, number, 0 FROM numbers(4);
ALTER TABLE t_stored ADD COLUMN a Int64 DEFAULT x * 10;
ALTER TABLE t_stored MATERIALIZE COLUMN a;
ALTER TABLE t_stored UPDATE x = 100 WHERE id = 3, UPDATE y = a WHERE 1;
SELECT 'stored', id, y FROM t_stored ORDER BY id;
DROP TABLE t_stored;

-- MATERIALIZE COLUMN after an UPDATE of an input recomputes the column.
DROP TABLE IF EXISTS t_materialize;
CREATE TABLE t_materialize (id Int64, x Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_materialize SELECT number, number FROM numbers(4);
ALTER TABLE t_materialize ADD COLUMN a Int64 DEFAULT x * 10;
ALTER TABLE t_materialize UPDATE x = 100 WHERE id = 1, MATERIALIZE COLUMN a;
SELECT 'materialize', id, a FROM t_materialize ORDER BY id;
DROP TABLE t_materialize;

-- A column updated by a patch part keeps the patched value.
DROP TABLE IF EXISTS t_patch;
CREATE TABLE t_patch (id Int64, x Int64, y Int64) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO t_patch SELECT number, number, 0 FROM numbers(4);
ALTER TABLE t_patch ADD COLUMN a Int64 DEFAULT x * 10;
UPDATE t_patch SET a = -1 WHERE id = 1;
ALTER TABLE t_patch UPDATE x = 100 WHERE id = 3, UPDATE y = a WHERE 1;
SELECT 'patch', id, y FROM t_patch ORDER BY id;
DROP TABLE t_patch;
