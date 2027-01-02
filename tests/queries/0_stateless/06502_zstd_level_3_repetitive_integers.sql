-- ZSTD(3) and ZSTD(4) take the long matches of repeating 8-byte values: https://github.com/ClickHouse/ClickHouse/issues/141644

DROP TABLE IF EXISTS t_zstd_level_3_repetitive;

CREATE TABLE t_zstd_level_3_repetitive
(
    n UInt64,
    a UInt64 CODEC(ZSTD(3)),
    b UInt64 CODEC(ZSTD(3)),
    c UInt64 CODEC(ZSTD(4))
)
ENGINE = MergeTree ORDER BY n
SETTINGS min_bytes_for_wide_part = 0, min_compress_block_size = 65536, max_compress_block_size = 65536,
    ratio_of_defaults_for_sparse_serialization = 1;

INSERT INTO t_zstd_level_3_repetitive
SELECT number, 100000 + number % 33, 4000000000 + number % 33, 4000000000 + number % 33 FROM numbers(1000000);
OPTIMIZE TABLE t_zstd_level_3_repetitive FINAL;

SELECT column, sum(column_data_uncompressed_bytes) / sum(column_data_compressed_bytes) > 50
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_zstd_level_3_repetitive' AND active AND column IN ('a', 'b', 'c')
GROUP BY column
ORDER BY column;

SELECT countIf(a != 100000 + n % 33), countIf(b != 4000000000 + n % 33), countIf(c != 4000000000 + n % 33), count()
FROM t_zstd_level_3_repetitive;

DROP TABLE t_zstd_level_3_repetitive;
