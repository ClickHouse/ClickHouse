-- A block of a read with the columns cache is extended to end at a stripe of the cache (eight granules here).
-- It was extended up to twice the rows asked for: with blocks of one granule, the last two granules of every stripe
-- came as one block, and everything computed from a block took twice the memory. Now a block grows by a quarter at most.

DROP TABLE IF EXISTS t_columns_cache_block_growth;

CREATE TABLE t_columns_cache_block_growth (k UInt64, s String)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8192, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_columns_cache_block_growth SELECT number, toString(number) FROM numbers(200000);
-- One part with three whole stripes, whatever the sizes of the inserted blocks are.
OPTIMIZE TABLE t_columns_cache_block_growth FINAL;

SET use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1;
SET max_block_size = 8192, preferred_block_size_bytes = 0;

SELECT 'filling the cache', max(blockSize()) <= 8192, sum(cityHash64(s)) FROM t_columns_cache_block_growth;
SELECT 'from the cache', max(blockSize()) <= 8192, sum(cityHash64(s)) FROM t_columns_cache_block_growth;
SELECT 'without writes', max(blockSize()) <= 8192, sum(cityHash64(s)) FROM t_columns_cache_block_growth SETTINGS enable_writes_to_columns_cache = 0;
SELECT 'without reads', max(blockSize()) <= 8192, sum(cityHash64(s)) FROM t_columns_cache_block_growth SETTINGS enable_reads_from_columns_cache = 0;
SELECT 'without the cache', max(blockSize()) <= 8192, sum(cityHash64(s)) FROM t_columns_cache_block_growth SETTINGS use_columns_cache = 0;

-- A block still grows to the end of a stripe that is near: after three blocks of 16000 rows, 17536 rows of a stripe
-- remain, which is less than a quarter more. One reader takes whole stripes, so the query is in one thread on one replica.
SELECT 'a quarter', max(blockSize()) BETWEEN 16001 AND 20000 FROM t_columns_cache_block_growth
SETTINGS max_block_size = 16000, max_threads = 1, enable_parallel_replicas = 0;

DROP TABLE t_columns_cache_block_growth;
