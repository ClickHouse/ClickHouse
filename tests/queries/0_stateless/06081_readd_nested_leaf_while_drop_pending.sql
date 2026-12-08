-- A `Nested` leaf dropped and added again while the DROP mutation is pending must be read as defaults, like an
-- ordinary column. The reader asks for the leaf as a subcolumn of its parent (`n.d` as the subcolumn `d` of `n`),
-- while the drop is recorded under the flattened name `n.d`, so the stale values were read from the part.

DROP TABLE IF EXISTS t_readd_nested_wide;
DROP TABLE IF EXISTS t_readd_nested_compact;

CREATE TABLE t_readd_nested_wide (id UInt64, x String, `n.a` Array(String), `n.d` Array(String))
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

CREATE TABLE t_readd_nested_compact (id UInt64, x String, `n.a` Array(String), `n.d` Array(String))
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000;

INSERT INTO t_readd_nested_wide VALUES (1, 'old', ['a', 'b'], ['old1', 'old2']);
INSERT INTO t_readd_nested_compact VALUES (1, 'old', ['a', 'b'], ['old1', 'old2']);

SYSTEM STOP MERGES t_readd_nested_wide;
SYSTEM STOP MERGES t_readd_nested_compact;

ALTER TABLE t_readd_nested_wide DROP COLUMN x, DROP COLUMN `n.d` SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_readd_nested_wide ADD COLUMN x String, ADD COLUMN `n.d` Array(String), ADD COLUMN c String DEFAULT arrayStringConcat(`n.d`);
ALTER TABLE t_readd_nested_compact DROP COLUMN x, DROP COLUMN `n.d` SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_readd_nested_compact ADD COLUMN x String, ADD COLUMN `n.d` Array(String), ADD COLUMN c String DEFAULT arrayStringConcat(`n.d`);

SELECT 'wide', id, x, `n.a`, `n.d`, c FROM t_readd_nested_wide ORDER BY id;
SELECT 'compact', id, x, `n.a`, `n.d`, c FROM t_readd_nested_compact ORDER BY id;

SYSTEM START MERGES t_readd_nested_wide;
SYSTEM START MERGES t_readd_nested_compact;
ALTER TABLE t_readd_nested_wide DELETE WHERE 0 SETTINGS mutations_sync = 2;
ALTER TABLE t_readd_nested_compact DELETE WHERE 0 SETTINGS mutations_sync = 2;

SELECT 'wide', id, x, `n.a`, `n.d`, c FROM t_readd_nested_wide ORDER BY id;
SELECT 'compact', id, x, `n.a`, `n.d`, c FROM t_readd_nested_compact ORDER BY id;

DROP TABLE t_readd_nested_wide;
DROP TABLE t_readd_nested_compact;
