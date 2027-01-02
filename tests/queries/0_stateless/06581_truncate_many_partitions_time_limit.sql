-- Tags: no-replicated-database, no-shared-merge-tree
-- no-replicated-database: the queries over their limit would go through the DDL queue of the database
-- no-shared-merge-tree: checks the empty parts that MergeTree writes

CREATE TABLE src (p UInt32) ENGINE = MergeTree PARTITION BY p ORDER BY tuple();
CREATE TABLE dst AS src;
INSERT INTO src SELECT number FROM numbers(20) SETTINGS max_partitions_per_insert_block = 0, async_insert = 0;

TRUNCATE TABLE src SETTINGS max_execution_time = 0.00001; -- { serverError TIMEOUT_EXCEEDED }
ALTER TABLE src DROP PARTITION ALL SETTINGS max_execution_time = 0.00001, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }
ALTER TABLE src DETACH PARTITION ALL SETTINGS max_execution_time = 0.00001; -- { serverError TIMEOUT_EXCEEDED }
ALTER TABLE src MOVE PARTITION 1 TO TABLE dst SETTINGS max_execution_time = 0.00001; -- { serverError TIMEOUT_EXCEEDED }

SELECT count() FROM src;
SELECT count() FROM dst;
SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'src';

TRUNCATE TABLE src;
SELECT count() FROM src;

DROP TABLE src, dst;
