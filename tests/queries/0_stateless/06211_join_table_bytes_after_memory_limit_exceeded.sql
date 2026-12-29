-- An insert into a `Join` table throws at the memory limit before it adds a row. The table releases the block, so
-- `total_bytes` is as before the insert, and the next insert sizes its tables only for the keys the table holds, so it fits in 32 MiB.
CREATE TABLE j_06211 (k UInt64, v UInt64) ENGINE = Join(ALL, LEFT, k) SETTINGS persistent = 0;
INSERT INTO j_06211 SELECT number, number FROM numbers(1000);

CREATE TABLE before_insert ENGINE = Memory AS
SELECT total_bytes FROM system.tables WHERE database = currentDatabase() AND name = 'j_06211';

INSERT INTO j_06211 SELECT number + 1000, number FROM numbers(1000000)
SETTINGS max_threads = 1, max_block_size = 1000000, max_memory_usage = '25Mi'; -- { serverError MEMORY_LIMIT_EXCEEDED }

SELECT total_rows, total_bytes = (SELECT total_bytes FROM before_insert)
FROM system.tables WHERE database = currentDatabase() AND name = 'j_06211';

INSERT INTO j_06211 SETTINGS max_memory_usage = '32Mi' VALUES (1, 2);
SELECT count(), sum(v) FROM j_06211 SETTINGS optimize_trivial_count_query = 0;
DROP TABLE before_insert;
DROP TABLE j_06211;
