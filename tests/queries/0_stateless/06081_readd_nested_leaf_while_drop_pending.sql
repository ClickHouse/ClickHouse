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

-- An array sibling survives: the size of the re-added leaf is the sibling's, whatever the read order and optimizer setting.
DROP TABLE IF EXISTS t_readd_nested_size;
CREATE TABLE t_readd_nested_size (id UInt64, `n.a` Array(String), `n.d` Array(String))
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_readd_nested_size VALUES (1, ['a', 'b'], ['old1', 'old2']);

SYSTEM STOP MERGES t_readd_nested_size;
ALTER TABLE t_readd_nested_size DROP COLUMN `n.d` SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_readd_nested_size ADD COLUMN `n.d` Array(String);

SELECT 'size, optimize_functions_to_subcolumns = 0', length(`n.d`) FROM t_readd_nested_size SETTINGS optimize_functions_to_subcolumns = 0;
SELECT 'size, optimize_functions_to_subcolumns = 1', length(`n.d`) FROM t_readd_nested_size SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'empty', count() FROM t_readd_nested_size WHERE empty(`n.d`) SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'size first', `n.d`.size0, `n.a` FROM t_readd_nested_size;
SELECT 'size last', `n.a`, `n.d`.size0 FROM t_readd_nested_size;

SYSTEM START MERGES t_readd_nested_size;
ALTER TABLE t_readd_nested_size DELETE WHERE 0 SETTINGS mutations_sync = 2;

DROP TABLE t_readd_nested_size;

-- A JSON path of a surviving member (`n.x.y.z` of `n.x`) is not the cleared member `n.x.y`.
DROP TABLE IF EXISTS t_clear_nested_json_path;
CREATE TABLE t_clear_nested_json_path (`n.x` Array(JSON(y.z UInt64)), `n.x.y` Array(Tuple(old UInt64, z UInt64)))
ENGINE = MergeTree ORDER BY tuple() SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_level_for_wide_part = 0;

INSERT INTO t_clear_nested_json_path VALUES (['{"y":{"z":7}}'], [(1, 5)]);

SYSTEM STOP MERGES t_clear_nested_json_path;
ALTER TABLE t_clear_nested_json_path CLEAR COLUMN `n.x.y` SETTINGS mutations_sync = 0, alter_sync = 0;

SELECT 'json path, pending', `n.x.y.z` FROM t_clear_nested_json_path;
SELECT 'json path and cleared member, pending', `n.x.y`, `n.x.y.z` FROM t_clear_nested_json_path;

DROP TABLE t_clear_nested_json_path;

-- A dropped member added again as a scalar is not a member of the group: it is read as a missing column.
DROP TABLE IF EXISTS t_readd_nested_as_scalar;
CREATE TABLE t_readd_nested_as_scalar (id UInt64, `n.a` Array(String), `n.d` Array(String))
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_readd_nested_as_scalar VALUES (1, ['a', 'b'], ['old1', 'old2']);

SYSTEM STOP MERGES t_readd_nested_as_scalar;
ALTER TABLE t_readd_nested_as_scalar DROP COLUMN `n.d` SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_readd_nested_as_scalar ADD COLUMN `n.d` String;

SELECT 'as scalar, while the drop is pending', `n.a`, `n.d` FROM t_readd_nested_as_scalar;
SELECT 'as scalar, alone', `n.d` FROM t_readd_nested_as_scalar;

SYSTEM START MERGES t_readd_nested_as_scalar;
ALTER TABLE t_readd_nested_as_scalar DELETE WHERE 0 SETTINGS mutations_sync = 2;

SELECT 'as scalar, after it materialized', `n.a`, `n.d` FROM t_readd_nested_as_scalar;

DROP TABLE t_readd_nested_as_scalar;
