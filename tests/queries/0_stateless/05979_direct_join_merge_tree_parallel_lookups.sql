-- A `direct` JOIN over a `MergeTree` table: the lookups of the left keys are squashed and made in parallel.

SET enable_analyzer = 1, join_algorithm = 'direct', query_plan_join_swap_table = 0;

DROP TABLE IF EXISTS dim;
DROP TABLE IF EXISTS dim_many;

CREATE TABLE dim (k UInt64, payload UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';
INSERT INTO dim SELECT number, number * 10 FROM numbers(131072);

-- 256 rows for a key.
CREATE TABLE dim_many (k UInt64, payload UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO dim_many SELECT number % 2, number FROM numbers(512);

SELECT 'Parallel lookups';
SELECT count(), sum(f.k), sum(d.payload)
FROM (SELECT cityHash64(number) % 200000 AS k FROM numbers(300000)) AS f LEFT JOIN dim AS d ON f.k = d.k
SETTINGS max_threads = 8, join_algorithm = 'hash';
SELECT count(), sum(f.k), sum(d.payload)
FROM (SELECT cityHash64(number) % 200000 AS k FROM numbers(300000)) AS f LEFT JOIN dim AS d ON f.k = d.k
SETTINGS max_threads = 8;
SELECT count(), sum(f.k), sum(d.payload)
FROM (SELECT cityHash64(number) % 200000 AS k FROM numbers(300000)) AS f INNER JOIN dim AS d ON f.k = d.k
SETTINGS max_threads = 8;
SELECT countIf(explain LIKE '%ScatterByKeyRanges%') > 0
FROM (
    EXPLAIN PIPELINE SELECT count()
    FROM (SELECT cityHash64(number) % 200000 AS k FROM numbers(300000)) AS f LEFT JOIN dim AS d ON f.k = d.k
    SETTINGS max_threads = 8
);

SELECT 'A join of many rows for a key keeps blocks of max_block_size';
SELECT max(blockSize()) < 2 * 128 * 256
FROM (SELECT number % 2 AS k FROM numbers(4096)) AS f LEFT ALL JOIN dim_many AS d ON f.k = d.k
SETTINGS max_threads = 1, max_block_size = 128;

SELECT 'LIMIT does not wait for a full block';
SELECT d.payload
FROM (SELECT number % 100 AS k FROM numbers(20000000) WHERE cityHash64(number) % 100000 = cityHash64(toUInt64(0)) % 100000) AS f
LEFT ALL JOIN dim AS d ON f.k = d.k
LIMIT 1
SETTINGS max_threads = 1, max_block_size = 65409
FORMAT Null;

SELECT 'Keys of one granule are looked up once';
SELECT sum(d.payload)
FROM (SELECT cityHash64(number) % 64 AS k FROM numbers(1048576)) AS f LEFT ALL JOIN dim AS d ON f.k = d.k
SETTINGS max_threads = 8, max_block_size = 32768;

SYSTEM FLUSH LOGS query_log;

SELECT read_rows < 1000000
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND query LIKE '%numbers(20000000)%' AND query NOT LIKE '%query_log%';

-- A lookup of a block reads a granule: 32 blocks and 32 granules, not 8 times as many.
SELECT read_rows < 1048576 + 2 * 32 * 8192
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND query LIKE '%numbers(1048576)%' AND query NOT LIKE '%query_log%';

DROP TABLE dim;
DROP TABLE dim_many;
