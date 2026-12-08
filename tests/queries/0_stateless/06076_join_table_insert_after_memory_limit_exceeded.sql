-- A failed insert into a `Join` table adds no rows, and the next insert sizes its tables only for the keys the table holds.

DROP TABLE IF EXISTS j_06076;
CREATE TABLE j_06076 (k UInt64, v UInt64) ENGINE = Join(ANY, LEFT, k) SETTINGS persistent = 0;

INSERT INTO j_06076 SELECT number, number FROM numbers(1000);
INSERT INTO j_06076 SELECT number + 1000, number FROM numbers(1000000) SETTINGS max_block_size = 1000000, max_memory_usage = '25Mi'; -- { serverError MEMORY_LIMIT_EXCEEDED }
INSERT INTO j_06076 SETTINGS max_memory_usage = '32Mi' VALUES (2000000, 2000000);
SELECT count(), countIf(k = 2000000) FROM j_06076 SETTINGS optimize_trivial_count_query = 0;

DROP TABLE j_06076;
