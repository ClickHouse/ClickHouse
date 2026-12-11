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
