-- A mutation with several commands on a column added by ADD COLUMN ... DEFAULT, which the part does not store,
-- gives the same result as running the commands one by one.

SET mutations_sync = 2;

-- REWRITE PARTS, the DEFAULT reading subcolumns of other unstored DEFAULT columns and a flattened Nested column.
DROP TABLE IF EXISTS t_rewrite_parts;
CREATE TABLE t_rewrite_parts (id Int64, x Int64, n Nested(e Int64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_rewrite_parts SELECT number, number, range(number) FROM numbers(3);
ALTER TABLE t_rewrite_parts ADD COLUMN b Tuple(p Int64) DEFAULT tuple(x);
ALTER TABLE t_rewrite_parts ADD COLUMN arr Array(Int64) DEFAULT range(x);
ALTER TABLE t_rewrite_parts ADD COLUMN a Int64 DEFAULT b.p * 100 + arr.size0 * 10 + length(n);
ALTER TABLE t_rewrite_parts REWRITE PARTS;
SELECT 'rewrite_parts', id, a FROM t_rewrite_parts ORDER BY id;
DROP TABLE t_rewrite_parts;

-- APPLY DELETED MASK of rows deleted before the DEFAULT columns were added.
DROP TABLE IF EXISTS t_apply_deleted_mask;
CREATE TABLE t_apply_deleted_mask (id Int64, x Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_apply_deleted_mask SELECT number, number FROM numbers(3);
DELETE FROM t_apply_deleted_mask WHERE id = 1;
ALTER TABLE t_apply_deleted_mask ADD COLUMN b Tuple(p Int64) DEFAULT tuple(x);
ALTER TABLE t_apply_deleted_mask ADD COLUMN a Int64 DEFAULT b.p * 10;
ALTER TABLE t_apply_deleted_mask APPLY DELETED MASK;
SELECT 'apply_deleted_mask', id, a FROM t_apply_deleted_mask ORDER BY id;
DROP TABLE t_apply_deleted_mask;

-- The DEFAULT reads an unstored DEFAULT Nested element, as a flattened Nested column and by its dotted name, after an UPDATE of its input (compact part).
DROP TABLE IF EXISTS t_nested_input_compact;
CREATE TABLE t_nested_input_compact (id Int64, x Int64) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000000;
INSERT INTO t_nested_input_compact SELECT number, number FROM numbers(3);
ALTER TABLE t_nested_input_compact ADD COLUMN `n.e` Array(Int64) DEFAULT range(x);
ALTER TABLE t_nested_input_compact ADD COLUMN a Int64 DEFAULT length(n) * 100 + n.e[-1];
ALTER TABLE t_nested_input_compact UPDATE x = x + 2 WHERE id = 1, MATERIALIZE COLUMN a;
SELECT DISTINCT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_nested_input_compact' AND active;
SELECT 'nested_input_compact', id, x, `n.e`, a FROM t_nested_input_compact ORDER BY id;
DROP TABLE t_nested_input_compact;

-- Same (wide part).
DROP TABLE IF EXISTS t_nested_input_wide;
CREATE TABLE t_nested_input_wide (id Int64, x Int64) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_nested_input_wide SELECT number, number FROM numbers(3);
ALTER TABLE t_nested_input_wide ADD COLUMN `n.e` Array(Int64) DEFAULT range(x);
ALTER TABLE t_nested_input_wide ADD COLUMN a Int64 DEFAULT length(n) * 100 + n.e[-1];
ALTER TABLE t_nested_input_wide UPDATE x = x + 2 WHERE id = 1, MATERIALIZE COLUMN a;
SELECT DISTINCT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_nested_input_wide' AND active;
SELECT 'nested_input_wide', id, x, `n.e`, a FROM t_nested_input_wide ORDER BY id;
DROP TABLE t_nested_input_wide;

-- DELETE predicate and the columns DELETE writes.
DROP TABLE IF EXISTS t_delete;
CREATE TABLE t_delete (id Int64, x Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_delete SELECT number, number FROM numbers(4);
ALTER TABLE t_delete ADD COLUMN a Int64 DEFAULT x * 10;
ALTER TABLE t_delete UPDATE x = 100 WHERE id IN (2, 3), DELETE WHERE a = 1000 AND id = 2;
SELECT 'delete', id, x, a FROM t_delete ORDER BY id;
DROP TABLE t_delete;

-- UPDATE of an input, UPDATE of the column, MATERIALIZE COLUMN.
DROP TABLE IF EXISTS t_combined;
CREATE TABLE t_combined (id Int64, x Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_combined SELECT number, number FROM numbers(4);
ALTER TABLE t_combined ADD COLUMN a Int64 DEFAULT x * 10;
ALTER TABLE t_combined UPDATE x = 100 WHERE id = 3, UPDATE a = -1 WHERE id IN (1, 2), MATERIALIZE COLUMN a;
SELECT 'combined', id, x, a FROM t_combined ORDER BY id;
DROP TABLE t_combined;

-- A second MATERIALIZE COLUMN keeps what the first one wrote.
DROP TABLE IF EXISTS t_materialize_twice;
CREATE TABLE t_materialize_twice (id Int64, x Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_materialize_twice SELECT number, number FROM numbers(4);
ALTER TABLE t_materialize_twice ADD COLUMN a Int64 DEFAULT x * 10;
ALTER TABLE t_materialize_twice MATERIALIZE COLUMN a, UPDATE x = 100 WHERE id = 3, MATERIALIZE COLUMN a;
SELECT 'materialize_twice', id, x, a FROM t_materialize_twice ORDER BY id;
DROP TABLE t_materialize_twice;

-- The DEFAULT reads a stored column, which does not change when its own input does.
DROP TABLE IF EXISTS t_stored_input;
CREATE TABLE t_stored_input (id Int64, x Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_stored_input SELECT number, number FROM numbers(4);
ALTER TABLE t_stored_input ADD COLUMN b Int64 DEFAULT x + 1;
ALTER TABLE t_stored_input MATERIALIZE COLUMN b;
ALTER TABLE t_stored_input ADD COLUMN a Int64 DEFAULT b * 10;
ALTER TABLE t_stored_input UPDATE a = -1 WHERE id = 1, UPDATE x = 100 WHERE id = 3, MATERIALIZE COLUMN a;
SELECT 'stored_input', id, x, b, a FROM t_stored_input ORDER BY id;
DROP TABLE t_stored_input;

-- The DEFAULT reads a column with a dotted name, which an UPDATE of the column named by its prefix does not change.
DROP TABLE IF EXISTS t_dotted;
CREATE TABLE t_dotted (id Int64, a Int64, `a.b` Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_dotted SELECT number, number, number + 10 FROM numbers(3);
ALTER TABLE t_dotted ADD COLUMN d Int64 DEFAULT `a.b` * 10;
ALTER TABLE t_dotted UPDATE d = -1 WHERE id = 1, UPDATE a = 100 WHERE id = 2, MATERIALIZE COLUMN d;
SELECT 'dotted', id, a, `a.b`, d FROM t_dotted ORDER BY id;
DROP TABLE t_dotted;

-- The DEFAULT reads a field of a lambda argument named like a column, which an UPDATE of that column does not change.
DROP TABLE IF EXISTS t_lambda;
CREATE TABLE t_lambda (id Int64, arr Array(Tuple(a Int64)), v Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_lambda SELECT number, [tuple(number + 10)], number FROM numbers(3);
ALTER TABLE t_lambda ADD COLUMN d Int64 DEFAULT arrayMap(v -> v.a, arr)[1];
ALTER TABLE t_lambda UPDATE d = -1 WHERE id = 1, UPDATE v = 100 WHERE id = 2, MATERIALIZE COLUMN d;
SELECT 'lambda_argument', id, v, d FROM t_lambda ORDER BY id;
DROP TABLE t_lambda;

-- An alias in the body of a lambda does not hide the column `z` outside of the lambda.
DROP TABLE IF EXISTS t_alias_in_lambda;
CREATE TABLE t_alias_in_lambda (id Int64, z Int64, arr Array(Int64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_alias_in_lambda SELECT number, number, [number] FROM numbers(3);
ALTER TABLE t_alias_in_lambda ADD COLUMN a Int64 DEFAULT arrayMap(v -> (v + 1 AS z), arr)[1] + z;
ALTER TABLE t_alias_in_lambda UPDATE z = 100 WHERE id IN (1, 2), DELETE WHERE a IN (3, 103);
SELECT 'alias_in_lambda', id, z, a FROM t_alias_in_lambda ORDER BY id;
DROP TABLE t_alias_in_lambda;

-- An alias outside of the lambdas hides the column `z` everywhere, also before it, in a lambda
-- and in the expression of an alias `z` in a lambda.
DROP TABLE IF EXISTS t_alias_outside_lambda;
CREATE TABLE t_alias_outside_lambda (id Int64, x Int64, z Int64, arr Array(Int64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_alias_outside_lambda SELECT number, number, number, [number] FROM numbers(3);
ALTER TABLE t_alias_outside_lambda ADD COLUMN b Int64
    DEFAULT z + arrayMap(v -> v + z, arr)[1] + arrayMap(v -> (z + v AS z), arr)[1] + (x + 1 AS z);
ALTER TABLE t_alias_outside_lambda UPDATE b = -1 WHERE id = 1, UPDATE z = 100 WHERE 1, MATERIALIZE COLUMN b;
SELECT 'alias_outside_lambda', id, z, b FROM t_alias_outside_lambda ORDER BY id;
DROP TABLE t_alias_outside_lambda;

-- Inside the expression of the aliases `x` and `w`, `x` and `w` are the columns.
DROP TABLE IF EXISTS t_alias_self;
CREATE TABLE t_alias_self (id Int64, x Int64, w Int64, y Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_alias_self SELECT number, number, number, 0 FROM numbers(3);
ALTER TABLE t_alias_self ADD COLUMN c Int64 DEFAULT (x AS x) * 10 + (w + 1 AS w);
ALTER TABLE t_alias_self UPDATE x = 100 WHERE id = 1, UPDATE w = 100 WHERE id = 2, UPDATE y = c WHERE 1;
SELECT 'alias_self', id, x, w, y FROM t_alias_self ORDER BY id;
DROP TABLE t_alias_self;

-- An alias `t` does not hide the column `t.p`.
DROP TABLE IF EXISTS t_alias_prefix;
CREATE TABLE t_alias_prefix (id Int64, x Int64, `t.p` Int64, y Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_alias_prefix SELECT number, number, number, 0 FROM numbers(3);
ALTER TABLE t_alias_prefix ADD COLUMN b Int64 DEFAULT (x + 1 AS t) + t.p;
ALTER TABLE t_alias_prefix UPDATE `t.p` = 100 WHERE id = 1, UPDATE y = b WHERE 1;
SELECT 'alias_prefix', id, `t.p`, y FROM t_alias_prefix ORDER BY id;
DROP TABLE t_alias_prefix;
