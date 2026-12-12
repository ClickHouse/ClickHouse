-- A `Nested` leaf dropped and added again while the DROP mutation is pending must be read as defaults, like an
-- ordinary column. The reader asks for the leaf as a subcolumn of its parent (`n.d` as the subcolumn `d` of `n`),
-- while the drop is recorded under the flattened name `n.d`, so the stale values were read from the part.

DROP TABLE IF EXISTS t_readd_nested;
CREATE TABLE t_readd_nested (id UInt64, x String, `n.a` Array(String), `n.d` Array(String))
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0;

INSERT INTO t_readd_nested VALUES (1, 'old', ['a', 'b'], ['old1', 'old2']);

-- Stands in for a mutation that is still running on a big table.
SYSTEM STOP MERGES t_readd_nested;
ALTER TABLE t_readd_nested DROP COLUMN x, DROP COLUMN `n.d` SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_readd_nested ADD COLUMN x String, ADD COLUMN `n.d` Array(String),
    ADD COLUMN c String DEFAULT arrayStringConcat(`n.d`);

SELECT 'while the drop is pending', id, x, `n.a`, `n.d`, c FROM t_readd_nested;
SELECT 'no sibling is read', id, c, `n.d` FROM t_readd_nested;
SELECT 'arrayJoin', count() FROM (SELECT arrayJoin(`n.d`) FROM t_readd_nested);

SYSTEM START MERGES t_readd_nested;
ALTER TABLE t_readd_nested DELETE WHERE 0 SETTINGS mutations_sync = 2;

SELECT 'after it materialized', id, x, `n.a`, `n.d`, c FROM t_readd_nested;

DROP TABLE t_readd_nested;

-- A leaf holding a tuple with an array has a second, private level of sizes: it must read as defaults too.
DROP TABLE IF EXISTS t_readd_nested_tuple;
CREATE TABLE t_readd_nested_tuple (id UInt64, `n.a` Array(String), `n.d` Array(Tuple(s String, a Array(UInt64))))
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_readd_nested_tuple VALUES (1, ['a', 'b'], [('old1', [1, 2]), ('old2', [3])]);

SYSTEM STOP MERGES t_readd_nested_tuple;
ALTER TABLE t_readd_nested_tuple DROP COLUMN `n.d` SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_readd_nested_tuple ADD COLUMN `n.d` Array(Tuple(s String, a Array(UInt64)));

SELECT 'tuple, while the drop is pending', `n.a`, `n.d` FROM t_readd_nested_tuple;
SELECT 'tuple, no sibling is read', `n.d` FROM t_readd_nested_tuple;

SYSTEM START MERGES t_readd_nested_tuple;
ALTER TABLE t_readd_nested_tuple DELETE WHERE 0 SETTINGS mutations_sync = 2;

SELECT 'tuple, after it materialized', `n.a`, `n.d` FROM t_readd_nested_tuple;

DROP TABLE t_readd_nested_tuple;

-- No member of the group survives the drop (the only leaf, or all of them): the old lengths must not be kept.
DROP TABLE IF EXISTS t_readd_nested_only;
CREATE TABLE t_readd_nested_only (id UInt64, `n.d` Array(String))
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_readd_nested_only VALUES (1, ['old1', 'old2']);

SYSTEM STOP MERGES t_readd_nested_only;
ALTER TABLE t_readd_nested_only DROP COLUMN `n.d` SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_readd_nested_only ADD COLUMN `n.d` Array(String);

SELECT 'only leaf, while the drop is pending', `n.d` FROM t_readd_nested_only;
SELECT 'only leaf, size subcolumn', length(`n.d`), `n.d`.size0 FROM t_readd_nested_only SETTINGS optimize_functions_to_subcolumns = 0;
SELECT 'only leaf, length to subcolumn', length(`n.d`), `n.d`.size0 FROM t_readd_nested_only SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'only leaf, empty to subcolumn', count() FROM t_readd_nested_only WHERE empty(`n.d`) SETTINGS optimize_functions_to_subcolumns = 1;

SYSTEM START MERGES t_readd_nested_only;
ALTER TABLE t_readd_nested_only DELETE WHERE 0 SETTINGS mutations_sync = 2;

SELECT 'only leaf, after it materialized', `n.d` FROM t_readd_nested_only;
SELECT 'only leaf, size subcolumn after it materialized', length(`n.d`), `n.d`.size0 FROM t_readd_nested_only SETTINGS optimize_functions_to_subcolumns = 1;

DROP TABLE t_readd_nested_only;

DROP TABLE IF EXISTS t_readd_nested_all;
CREATE TABLE t_readd_nested_all (id UInt64, `n.a` Array(String), `n.d` Array(String))
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_readd_nested_all VALUES (1, ['a', 'b'], ['old1', 'old2']);

SYSTEM STOP MERGES t_readd_nested_all;
ALTER TABLE t_readd_nested_all DROP COLUMN `n.a`, DROP COLUMN `n.d` SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_readd_nested_all ADD COLUMN `n.a` Array(String), ADD COLUMN `n.d` Array(String);

SELECT 'all leaves, while the drop is pending', `n.a`, `n.d` FROM t_readd_nested_all;

SYSTEM START MERGES t_readd_nested_all;
ALTER TABLE t_readd_nested_all DELETE WHERE 0 SETTINGS mutations_sync = 2;

SELECT 'all leaves, after it materialized', `n.a`, `n.d` FROM t_readd_nested_all;

DROP TABLE t_readd_nested_all;

-- The only other member is a scalar: it has no array sizes, so the leaf is read as an ordinary dropped column.
DROP TABLE IF EXISTS t_readd_nested_scalar;
CREATE TABLE t_readd_nested_scalar (id UInt64, `n.a` String, `n.d` Array(String))
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_readd_nested_scalar VALUES (1, 'scalar', ['old1', 'old2']);

SYSTEM STOP MERGES t_readd_nested_scalar;
ALTER TABLE t_readd_nested_scalar DROP COLUMN `n.d` SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_readd_nested_scalar ADD COLUMN `n.d` Array(String);

SELECT 'scalar sibling, while the drop is pending', `n.d` FROM t_readd_nested_scalar;
SELECT 'scalar sibling, length to subcolumn', length(`n.d`) FROM t_readd_nested_scalar SETTINGS optimize_functions_to_subcolumns = 1;

SYSTEM START MERGES t_readd_nested_scalar;
ALTER TABLE t_readd_nested_scalar DELETE WHERE 0 SETTINGS mutations_sync = 2;

SELECT 'scalar sibling, after it materialized', `n.d` FROM t_readd_nested_scalar;

DROP TABLE t_readd_nested_scalar;
