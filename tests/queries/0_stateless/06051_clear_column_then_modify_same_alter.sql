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
