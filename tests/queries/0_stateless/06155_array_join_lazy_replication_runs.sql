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

-- More than 255 destination rows in runs of two: the type of the indexes is widened while runs are inserted.
DROP TABLE IF EXISTS array_join_runs_wide;
CREATE TABLE array_join_runs_wide (k UInt64, a Array(UInt8), b Array(UInt8)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO array_join_runs_wide SELECT number, [0, 1], [0, 1] FROM numbers(3000);
SELECT count(), sum(k + x + y) FROM array_join_runs_wide ARRAY JOIN a AS x ARRAY JOIN b AS y SETTINGS enable_lazy_columns_replication = 1, max_block_size = 4096, max_threads = 1;
SELECT count(), sum(k + x + y) FROM array_join_runs_wide ARRAY JOIN a AS x ARRAY JOIN b AS y SETTINGS enable_lazy_columns_replication = 0, max_block_size = 4096, max_threads = 1;
DROP TABLE array_join_runs_wide;
