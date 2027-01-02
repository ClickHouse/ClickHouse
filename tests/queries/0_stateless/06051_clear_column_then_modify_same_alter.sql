-- Tags: no-replicated-database
-- CLEAR COLUMN keeps the column, so later commands of the same ALTER must still see it.
DROP TABLE IF EXISTS t_clear_modify;
CREATE TABLE t_clear_modify (x UInt8, y String DEFAULT 'Hello') ENGINE = MergeTree ORDER BY x;
INSERT INTO t_clear_modify VALUES (1, 'Stored');
ALTER TABLE t_clear_modify CLEAR COLUMN y, MODIFY COLUMN y DEFAULT 'World', COMMENT COLUMN y 'cleared';
SELECT name, default_expression, comment FROM system.columns WHERE database = currentDatabase() AND table = 't_clear_modify' ORDER BY name;
ALTER TABLE t_clear_modify CLEAR COLUMN y IN PARTITION tuple(), MODIFY COLUMN y DEFAULT 'Again', COMMENT COLUMN y 'cleared in partition';
SELECT name, default_expression, comment FROM system.columns WHERE database = currentDatabase() AND table = 't_clear_modify' ORDER BY name;
ALTER TABLE t_clear_modify DROP COLUMN y, MODIFY COLUMN y DEFAULT 'Again'; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
ALTER TABLE t_clear_modify CLEAR COLUMN y, RENAME COLUMN y TO z; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_clear_modify CLEAR COLUMN y IN PARTITION tuple(), RENAME COLUMN y TO z; -- { serverError NOT_IMPLEMENTED }
DROP TABLE t_clear_modify;

CREATE TABLE t_clear_nested (k UInt8, n Nested(a UInt8, b UInt8), `s.x` UInt8, `s.y` UInt8) ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
INSERT INTO t_clear_nested VALUES (1, [1], [2], 3, 4);
ALTER TABLE t_clear_nested CLEAR COLUMN n, RENAME COLUMN n.a TO n.c; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_clear_nested CLEAR COLUMN n IN PARTITION tuple(), RENAME COLUMN n.a TO n.c; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_clear_nested CLEAR COLUMN s, RENAME COLUMN s.x TO s.z; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
SELECT * FROM t_clear_nested;
DROP TABLE t_clear_nested;

DROP TABLE IF EXISTS t_clear_nested_apart;
CREATE TABLE t_clear_nested_apart (n Nested(a UInt8, b UInt8), k UInt8) ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
ALTER TABLE t_clear_nested_apart ADD COLUMN n.c Array(UInt8);
INSERT INTO t_clear_nested_apart VALUES ([1], [2], 3, [4]);
ALTER TABLE t_clear_nested_apart CLEAR COLUMN n, RENAME COLUMN n.c TO n.d; -- { serverError NOT_IMPLEMENTED }
SELECT * FROM t_clear_nested_apart;
DROP TABLE t_clear_nested_apart;
