-- Tags: memory-engine

-- Columns compressed in memory (`Memory` with `compress = 1`, compressed query cache entries) read back the same data
-- as uncompressed ones, for every kind of column that `ColumnCompressed` decompresses.

DROP TABLE IF EXISTS t_compressed;
DROP TABLE IF EXISTS t_plain;

CREATE TABLE t_compressed
(
    n UInt64,
    u8 UInt8,
    u64 UInt64,
    i256 Int256,
    d Decimal128(3),
    fs FixedString(16),
    s String,
    ns Nullable(String),
    r String
)
ENGINE = Memory SETTINGS compress = 1;

CREATE TABLE t_plain AS t_compressed ENGINE = Memory SETTINGS compress = 0;

-- Blocks of 32768 rows, so that every column of a block is big enough to be compressed. `r` does not compress.
INSERT INTO t_plain SELECT
    number,
    number % 7,
    intDiv(number, 3),
    toInt256(number) * 1000003,
    toDecimal128(number, 3),
    toFixedString(leftPad(toString(number % 1000), 16, '0'), 16),
    concat('https://example.com/page/', toString(number % 5000), '?q=', toString(number % 17)),
    if(number % 3 = 0, NULL, repeat('x', number % 10)),
    concat(unhex(hex(cityHash64(number))), unhex(hex(cityHash64(number, 1))))
FROM numbers(100000)
SETTINGS max_block_size = 32768, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;

INSERT INTO t_compressed SELECT * FROM t_plain SETTINGS max_block_size = 32768, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;

SELECT 'compressed', (SELECT total_bytes FROM system.tables WHERE database = currentDatabase() AND name = 't_compressed')
    < (SELECT total_bytes FROM system.tables WHERE database = currentDatabase() AND name = 't_plain') / 2;

SELECT 'all rows';
SELECT count() FROM t_compressed;
SELECT * FROM t_compressed ORDER BY n FORMAT Hash;
SELECT * FROM t_plain ORDER BY n FORMAT Hash;

SELECT 'filtered';
SELECT count(), sum(u64), sum(d), sum(length(r)) FROM t_compressed WHERE s LIKE '%/42?%' AND ns IS NOT NULL;
SELECT count(), sum(u64), sum(d), sum(length(r)) FROM t_plain WHERE s LIKE '%/42?%' AND ns IS NOT NULL;
SELECT max(i256), min(fs) FROM t_compressed WHERE u8 = 3;
SELECT max(i256), min(fs) FROM t_plain WHERE u8 = 3;

-- The second run reads the compressed entry of the query cache.
SELECT 'query cache';
SELECT * EXCEPT r FROM t_plain WHERE n < 10000 ORDER BY n SETTINGS max_block_size = 32768, use_query_cache = 0 FORMAT Hash;
SELECT * EXCEPT r FROM t_plain WHERE n < 10000 ORDER BY n
SETTINGS max_block_size = 32768, use_query_cache = 1, query_cache_compress_entries = 1, log_comment = '06314_store' FORMAT Hash;
SELECT * EXCEPT r FROM t_plain WHERE n < 10000 ORDER BY n
SETTINGS max_block_size = 32768, use_query_cache = 1, query_cache_compress_entries = 1, log_comment = '06314_hit' FORMAT Hash;

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['QueryCacheHits']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06314_store', '06314_hit')
ORDER BY log_comment DESC;

DROP TABLE t_compressed;
DROP TABLE t_plain;
