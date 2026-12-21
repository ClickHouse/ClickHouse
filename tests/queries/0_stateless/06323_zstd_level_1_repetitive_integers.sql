-- ZSTD(1) takes the long matches of repeating 8-byte values: https://github.com/ClickHouse/ClickHouse/issues/141644

DROP TABLE IF EXISTS t_zstd_repetitive;

CREATE TABLE t_zstd_repetitive
(
    n UInt64,
    a UInt64 CODEC(ZSTD(1)),
    b UInt64 CODEC(ZSTD(1))
)
ENGINE = MergeTree ORDER BY n
SETTINGS min_bytes_for_wide_part = 0, min_compress_block_size = 65536, max_compress_block_size = 65536,
    ratio_of_defaults_for_sparse_serialization = 1;

INSERT INTO t_zstd_repetitive SELECT number, number % 33, 4000000000 + number % 33 FROM numbers(1000000);
OPTIMIZE TABLE t_zstd_repetitive FINAL;

SELECT column, sum(column_data_uncompressed_bytes) / sum(column_data_compressed_bytes) > 50
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_zstd_repetitive' AND active AND column IN ('a', 'b')
GROUP BY column
ORDER BY column;

DROP TABLE t_zstd_repetitive;
