-- Tags: memory-engine, no-replicated-database
-- Tag no-replicated-database: an ALTER that mixes MODIFY SETTING with other commands is not allowed in a Replicated database

SET max_block_size = 65409; -- Default value

DROP TABLE IF EXISTS memory;
CREATE TABLE memory (i UInt32, s String) ENGINE = Memory;
ALTER TABLE memory RENAME COLUMN s TO s2, MODIFY SETTING fsync_part_directory = 0; -- { serverError UNKNOWN_SETTING }
ALTER TABLE memory ADD COLUMN j UInt32, MODIFY SETTING min_rows_to_keep = 100; -- { serverError SETTING_CONSTRAINT_VIOLATION }
SELECT engine_full FROM system.tables WHERE name = 'memory' and database = currentDatabase();
SELECT groupArray(name) FROM (SELECT name FROM system.columns WHERE table = 'memory' and database = currentDatabase() ORDER BY position);

INSERT INTO memory (i) SELECT * FROM numbers(0, 50) SETTINGS max_insert_threads = 1; -- 50 rows
INSERT INTO memory (i) SELECT * FROM numbers(50, 50) SETTINGS max_insert_threads = 1; -- 50 rows
INSERT INTO memory (i) SELECT * FROM numbers(100, 50) SETTINGS max_insert_threads = 1; -- 50 rows
ALTER TABLE memory ADD COLUMN j UInt32, MODIFY SETTING max_rows_to_keep = 60;
SELECT total_rows FROM system.tables WHERE name = 'memory' and database = currentDatabase(); -- 50 in total after deleting

INSERT INTO memory (i) SELECT * FROM numbers(150, 50) SETTINGS max_insert_threads = 1; -- 50 rows
SELECT total_rows FROM system.tables WHERE name = 'memory' and database = currentDatabase(); -- 50 in total after deleting
SELECT engine_full FROM system.tables WHERE name = 'memory' and database = currentDatabase();

DROP TABLE memory;

-- A mixed ALTER that is rejected when the new definition is stored changes nothing.
CREATE TEMPORARY TABLE memory_tmp (i UInt32, e UInt8 ALIAS 7) ENGINE = Memory;
INSERT INTO memory_tmp (i) SELECT * FROM numbers(0, 50) SETTINGS max_insert_threads = 1; -- 50 rows
INSERT INTO memory_tmp (i) SELECT * FROM numbers(50, 50) SETTINGS max_insert_threads = 1; -- 50 rows
ALTER TABLE memory_tmp DROP COLUMN i, MODIFY SETTING max_rows_to_keep = 10; -- { serverError EMPTY_LIST_OF_COLUMNS_PASSED }
SELECT count() FROM memory_tmp; -- 100, no rows deleted
INSERT INTO memory_tmp (i) SELECT * FROM numbers(100, 50) SETTINGS max_insert_threads = 1; -- 50 rows
SELECT count() FROM memory_tmp; -- 150, the new limit is not in effect
DROP TEMPORARY TABLE memory_tmp;
