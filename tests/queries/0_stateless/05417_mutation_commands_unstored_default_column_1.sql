-- A mutation with several commands on a column added by ADD COLUMN ... DEFAULT, which the part does not store,
-- gives the same result as running the commands one by one.

SET mutations_sync = 2;

-- MATERIALIZE COLUMN keeps an earlier UPDATE of the column (compact part).
DROP TABLE IF EXISTS t_compact;
CREATE TABLE t_compact (id Int64, x Int64) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000000;
INSERT INTO t_compact SELECT number, number FROM numbers(4);
ALTER TABLE t_compact ADD COLUMN a Int64 DEFAULT 7;
ALTER TABLE t_compact UPDATE a = -1 WHERE id IN (1, 2), MATERIALIZE COLUMN a;
SELECT DISTINCT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_compact' AND active;
SELECT 'compact', id, a FROM t_compact ORDER BY id;
DROP TABLE t_compact;

-- Same with an UPDATE in between of a column the DEFAULT does not read (wide part).
DROP TABLE IF EXISTS t_wide;
CREATE TABLE t_wide (id Int64, x Int64) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_wide SELECT number, number FROM numbers(4);
ALTER TABLE t_wide ADD COLUMN a Int64 DEFAULT 7;
ALTER TABLE t_wide UPDATE a = -1 WHERE id IN (1, 2), UPDATE x = x + 1 WHERE 1, MATERIALIZE COLUMN a;
SELECT DISTINCT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_wide' AND active;
SELECT 'wide', id, x, a FROM t_wide ORDER BY id;
DROP TABLE t_wide;

-- A command after an UPDATE of an input of the DEFAULT sees the DEFAULT of the new value.
DROP TABLE IF EXISTS t_update;
CREATE TABLE t_update (id Int64, x Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_update SELECT number, number FROM numbers(4);
ALTER TABLE t_update ADD COLUMN a Int64 DEFAULT x * 10;
ALTER TABLE t_update UPDATE x = 100 WHERE id = 3, UPDATE a = -1 WHERE id IN (1, 2);
SELECT 'update', id, x, a FROM t_update ORDER BY id;
DROP TABLE t_update;

-- Chain of defaults, ALIAS and a subcolumn of an unstored column.
DROP TABLE IF EXISTS t_chain;
CREATE TABLE t_chain (id Int64, x Int64, y Int64, z UInt8) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_chain SELECT number, number, 0, 0 FROM numbers(4);
ALTER TABLE t_chain ADD COLUMN b Int64 DEFAULT x + 1;
ALTER TABLE t_chain ADD COLUMN c Int64 DEFAULT b * 10;
ALTER TABLE t_chain ADD COLUMN cc Int64 ALIAS c;
ALTER TABLE t_chain ADD COLUMN n Nullable(Int64) DEFAULT if(x = 100, NULL, x);
ALTER TABLE t_chain UPDATE x = 100 WHERE id = 3, UPDATE y = cc WHERE 1, UPDATE z = n.null WHERE 1;
SELECT 'chain', id, x, y, z FROM t_chain ORDER BY id;
DROP TABLE t_chain;

-- Subcolumns inside the DEFAULT.
DROP TABLE IF EXISTS t_subcolumns;
CREATE TABLE t_subcolumns (id Int64, t Tuple(p Int64), n Nullable(Int64), y Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_subcolumns SELECT number, tuple(number), number, 0 FROM numbers(4);
ALTER TABLE t_subcolumns ADD COLUMN a Int64 DEFAULT t.p * 10;
ALTER TABLE t_subcolumns ADD COLUMN b UInt8 DEFAULT n.null;
ALTER TABLE t_subcolumns UPDATE t = tuple(100), n = NULL WHERE id = 3, UPDATE y = a + b WHERE 1;
SELECT 'subcolumns', id, y, a, b FROM t_subcolumns ORDER BY id;
DROP TABLE t_subcolumns;

-- Subcolumn of a Nested element inside the DEFAULT.
DROP TABLE IF EXISTS t_nested;
CREATE TABLE t_nested (id Int64, n Nested(e Int64), y Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_nested SELECT number, range(number), 0 FROM numbers(4);
ALTER TABLE t_nested ADD COLUMN a UInt64 DEFAULT n.e.size0;
ALTER TABLE t_nested UPDATE `n.e` = [1, 2, 3, 4, 5] WHERE id = 3, UPDATE y = a WHERE 1;
SELECT 'nested', id, n.e, y, a FROM t_nested ORDER BY id;
DROP TABLE t_nested;

-- The DEFAULT reads a flattened Nested column, an element of which an UPDATE changes.
DROP TABLE IF EXISTS t_nested_prefix;
CREATE TABLE t_nested_prefix (id Int64, n Nested(e Int64), y Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_nested_prefix SELECT number, range(number), 0 FROM numbers(3);
ALTER TABLE t_nested_prefix ADD COLUMN a UInt64 DEFAULT length(n);
ALTER TABLE t_nested_prefix UPDATE `n.e` = [1, 2, 3, 4, 5] WHERE id = 1, UPDATE y = a WHERE 1;
SELECT 'nested_prefix_read', id, n.e, y, a FROM t_nested_prefix ORDER BY id;
ALTER TABLE t_nested_prefix UPDATE a = 999 WHERE id = 99, UPDATE `n.e` = [6] WHERE id = 2, MATERIALIZE COLUMN a;
SELECT 'nested_prefix', id, n.e, y, a FROM t_nested_prefix ORDER BY id;
DROP TABLE t_nested_prefix;

-- Same with MATERIALIZE COLUMN after an UPDATE of the column that matches no row (wide part).
DROP TABLE IF EXISTS t_nested_prefix_wide;
CREATE TABLE t_nested_prefix_wide (id Int64, n Nested(e Int64)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_nested_prefix_wide SELECT number, range(number) FROM numbers(3);
ALTER TABLE t_nested_prefix_wide ADD COLUMN a UInt64 DEFAULT length(n);
ALTER TABLE t_nested_prefix_wide UPDATE a = 999 WHERE id = 99, MATERIALIZE COLUMN a;
SELECT DISTINCT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_nested_prefix_wide' AND active;
SELECT 'nested_prefix_wide', id, n.e, a FROM t_nested_prefix_wide ORDER BY id;
DROP TABLE t_nested_prefix_wide;

-- MATERIALIZE COLUMN keeps an earlier UPDATE of the column (compact part).
DROP TABLE IF EXISTS t_nested_prefix_match;
CREATE TABLE t_nested_prefix_match (id Int64, n Nested(e Int64)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000000;
INSERT INTO t_nested_prefix_match SELECT number, range(number) FROM numbers(3);
ALTER TABLE t_nested_prefix_match ADD COLUMN a UInt64 DEFAULT length(n);
ALTER TABLE t_nested_prefix_match UPDATE a = 999 WHERE id = 1, MATERIALIZE COLUMN a;
SELECT 'nested_prefix_match', id, n.e, a FROM t_nested_prefix_match ORDER BY id;
DROP TABLE t_nested_prefix_match;

-- The commands also read the subcolumn the DEFAULT reads.
DROP TABLE IF EXISTS t_subcolumn_read;
CREATE TABLE t_subcolumn_read (id Int64, t Tuple(p Int64), y Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_subcolumn_read SELECT number, tuple(number), 0 FROM numbers(4);
ALTER TABLE t_subcolumn_read ADD COLUMN a Int64 DEFAULT t.p * 10;
ALTER TABLE t_subcolumn_read UPDATE t = tuple(100) WHERE id = 3, UPDATE y = a + t.p WHERE t.p > 1, DELETE WHERE a = 30 AND t.p > 0;
SELECT 'subcolumn_read', id, t.p, y, a FROM t_subcolumn_read ORDER BY id;
DROP TABLE t_subcolumn_read;

-- The DEFAULT reads a subcolumn of an ALIAS column.
DROP TABLE IF EXISTS t_alias_subcolumn;
CREATE TABLE t_alias_subcolumn (id Int64, x Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_alias_subcolumn SELECT number, number FROM numbers(3);
ALTER TABLE t_alias_subcolumn ADD COLUMN b Tuple(p Int64) ALIAS tuple(x);
ALTER TABLE t_alias_subcolumn ADD COLUMN a Int64 DEFAULT b.p * 10;
ALTER TABLE t_alias_subcolumn UPDATE x = 100 WHERE id = 1, MATERIALIZE COLUMN a;
SELECT 'alias_subcolumn', id, x, a FROM t_alias_subcolumn ORDER BY id;
DROP TABLE t_alias_subcolumn;

-- The DEFAULT reads an ALIAS column, which a later command also reads.
DROP TABLE IF EXISTS t_alias;
CREATE TABLE t_alias (id Int64, x Int64, y Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_alias SELECT number, number, 0 FROM numbers(3);
ALTER TABLE t_alias ADD COLUMN b Int64 ALIAS x;
ALTER TABLE t_alias ADD COLUMN a Int64 DEFAULT b * 10;
ALTER TABLE t_alias UPDATE x = 100 WHERE id = 1, MATERIALIZE COLUMN a, UPDATE y = a + b WHERE 1;
SELECT 'alias', id, x, y, a FROM t_alias ORDER BY id;
DROP TABLE t_alias;

-- The DEFAULT reads a subcolumn of another unstored DEFAULT column.
DROP TABLE IF EXISTS t_default_subcolumn;
CREATE TABLE t_default_subcolumn (id Int64, x Int64, y Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_default_subcolumn SELECT number, number, 0 FROM numbers(3);
ALTER TABLE t_default_subcolumn ADD COLUMN b Tuple(p Int64) DEFAULT tuple(x);
ALTER TABLE t_default_subcolumn ADD COLUMN a Int64 DEFAULT b.p * 10;
ALTER TABLE t_default_subcolumn UPDATE x = tupleElement(b, 'p') + 98 WHERE 1, UPDATE y = a WHERE 1;
SELECT 'default_subcolumn', id, x, y FROM t_default_subcolumn ORDER BY id;
DROP TABLE t_default_subcolumn;

-- MATERIALIZE COLUMN after an UPDATE of the column that matches no row, the DEFAULT reading subcolumns of
-- other unstored DEFAULT columns (compact part).
DROP TABLE IF EXISTS t_default_subcolumns_compact;
CREATE TABLE t_default_subcolumns_compact (id Int64, x Int64) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000000;
INSERT INTO t_default_subcolumns_compact SELECT number, number FROM numbers(3);
ALTER TABLE t_default_subcolumns_compact ADD COLUMN b Tuple(p Int64) DEFAULT tuple(x);
ALTER TABLE t_default_subcolumns_compact ADD COLUMN arr Array(Int64) DEFAULT range(x);
ALTER TABLE t_default_subcolumns_compact ADD COLUMN n Nullable(Int64) DEFAULT nullIf(x, 1);
ALTER TABLE t_default_subcolumns_compact ADD COLUMN a Int64 DEFAULT b.p * 100 + arr.size0 * 10 + n.null;
ALTER TABLE t_default_subcolumns_compact UPDATE a = -1 WHERE id = 99, MATERIALIZE COLUMN a;
SELECT DISTINCT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_default_subcolumns_compact' AND active;
SELECT 'default_subcolumns_compact', id, a FROM t_default_subcolumns_compact ORDER BY id;
DROP TABLE t_default_subcolumns_compact;

-- Same (wide part).
DROP TABLE IF EXISTS t_default_subcolumns_wide;
CREATE TABLE t_default_subcolumns_wide (id Int64, x Int64) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_default_subcolumns_wide SELECT number, number FROM numbers(3);
ALTER TABLE t_default_subcolumns_wide ADD COLUMN b Tuple(p Int64) DEFAULT tuple(x);
ALTER TABLE t_default_subcolumns_wide ADD COLUMN arr Array(Int64) DEFAULT range(x);
ALTER TABLE t_default_subcolumns_wide ADD COLUMN n Nullable(Int64) DEFAULT nullIf(x, 1);
ALTER TABLE t_default_subcolumns_wide ADD COLUMN a Int64 DEFAULT b.p * 100 + arr.size0 * 10 + n.null;
ALTER TABLE t_default_subcolumns_wide UPDATE a = -1 WHERE id = 99, MATERIALIZE COLUMN a;
SELECT DISTINCT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_default_subcolumns_wide' AND active;
SELECT 'default_subcolumns_wide', id, a FROM t_default_subcolumns_wide ORDER BY id;
DROP TABLE t_default_subcolumns_wide;

-- Same with an UPDATE of an input in between.
DROP TABLE IF EXISTS t_default_subcolumns_input;
CREATE TABLE t_default_subcolumns_input (id Int64, x Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_default_subcolumns_input SELECT number, number FROM numbers(3);
ALTER TABLE t_default_subcolumns_input ADD COLUMN b Tuple(p Int64) DEFAULT tuple(x);
ALTER TABLE t_default_subcolumns_input ADD COLUMN arr Array(Int64) DEFAULT range(x);
ALTER TABLE t_default_subcolumns_input ADD COLUMN n Nullable(Int64) DEFAULT nullIf(x, 1);
ALTER TABLE t_default_subcolumns_input ADD COLUMN a Int64 DEFAULT b.p * 100 + arr.size0 * 10 + n.null;
ALTER TABLE t_default_subcolumns_input UPDATE a = -1 WHERE id = 99, UPDATE x = x + 100 WHERE id = 1, MATERIALIZE COLUMN a;
SELECT 'default_subcolumns_input', id, x, a FROM t_default_subcolumns_input ORDER BY id;
DROP TABLE t_default_subcolumns_input;
