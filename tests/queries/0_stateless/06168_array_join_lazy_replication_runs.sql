-- Rows replicated by ARRAY JOIN come in runs of the same source row. The result of sorting them must not depend
-- on lazy replication, also when runs cross blocks and when there are more than 255 distinct source rows.

DROP TABLE IF EXISTS array_join_runs;
CREATE TABLE array_join_runs (k UInt64, arr Array(UInt32), arr2 Array(UInt32), payload String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO array_join_runs SELECT sipHash64(number), range(number % 700), range(number % 3), repeat('x', 1000 + number % 50) FROM numbers(1000);

SELECT
    (SELECT count(), sum(cityHash64(k, x, y, payload)) FROM (SELECT k, x, y, payload FROM array_join_runs LEFT ARRAY JOIN arr AS x LEFT ARRAY JOIN arr2 AS y ORDER BY k, x, y LIMIT 100000) SETTINGS enable_lazy_columns_replication = 1, max_block_size = 777)
    = (SELECT count(), sum(cityHash64(k, x, y, payload)) FROM (SELECT k, x, y, payload FROM array_join_runs LEFT ARRAY JOIN arr AS x LEFT ARRAY JOIN arr2 AS y ORDER BY k, x, y LIMIT 100000) SETTINGS enable_lazy_columns_replication = 0, max_block_size = 777);

SELECT count(), sum(cityHash64(k, x, payload)) FROM (SELECT k, x, payload FROM array_join_runs ARRAY JOIN arr AS x ORDER BY k, x LIMIT 50000) SETTINGS enable_lazy_columns_replication = 1, max_block_size = 333;
SELECT count(), sum(cityHash64(k, x, payload)) FROM (SELECT k, x, payload FROM array_join_runs ARRAY JOIN arr AS x ORDER BY k, x LIMIT 50000) SETTINGS enable_lazy_columns_replication = 0, max_block_size = 333;

DROP TABLE array_join_runs;

-- The sort merges runs of two copies of 600 source rows from three blocks: the type of the indexes is widened while
-- runs are inserted.
DROP TABLE IF EXISTS array_join_runs_wide;
CREATE TABLE array_join_runs_wide (k UInt64, p String) ENGINE = Memory;
INSERT INTO array_join_runs_wide SELECT number, toString(number) FROM numbers(0, 200);
INSERT INTO array_join_runs_wide SELECT number, toString(number) FROM numbers(200, 200);
INSERT INTO array_join_runs_wide SELECT number, toString(number) FROM numbers(400, 200);
SELECT count(), sum(cityHash64(k, x, p)) FROM (SELECT k, x, p FROM array_join_runs_wide ARRAY JOIN [0, 1] AS x ORDER BY k % 64, k, x LIMIT 100000) SETTINGS max_threads = 1, max_block_size = 1024, enable_lazy_columns_replication = 1;
SELECT count(), sum(cityHash64(k, x, p)) FROM (SELECT k, x, p FROM array_join_runs_wide ARRAY JOIN [0, 1] AS x ORDER BY k % 64, k, x LIMIT 100000) SETTINGS max_threads = 1, max_block_size = 1024, enable_lazy_columns_replication = 0;
DROP TABLE array_join_runs_wide;
