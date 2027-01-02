-- Random settings limits: index_granularity=(8192, None); index_granularity_bytes=(1000000, None)
-- Behind `ALP`, level 3 of `ZSTD` stores the literals raw when Huffman coding makes them less than 4% smaller.
-- `NONE` hides `ALP` from `ZSTD`, so the columns with it show the size with the default rule of `ZSTD`.
-- Without a codec, merges try `ALP` followed by the default codec (`enable_adaptive_codec_selection`).

SET allow_suspicious_codecs = 1;

DROP TABLE IF EXISTS t_alp_zstd;

CREATE TABLE t_alp_zstd
(
    n UInt32,
    counter Float64 CODEC(ALP, ZSTD(3)),
    counter_default Float64 CODEC(ALP, Default),
    counter_no_codec Float64,
    counter_default_rule Float64 CODEC(ALP, NONE, ZSTD(3)),
    memory Float64 CODEC(ALP, ZSTD(3)),
    memory_default_rule Float64 CODEC(ALP, NONE, ZSTD(3))
)
ENGINE = MergeTree ORDER BY n
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_compress_block_size = 65536, max_compress_block_size = 65536,
    enable_adaptive_codec_selection = 1, default_compression_codec = 'ZSTD(3)';

INSERT INTO t_alp_zstd
SELECT number, counter, counter, counter, counter, memory, memory
FROM
(
    SELECT
        number,
        round(1e9 + number * 1e5 + sipHash64(number) % 10000000 / 100, 2) AS counter,
        4096 * (100000 + sipHash64(number, 1) % 1000) AS memory
    FROM numbers(200000)
);

OPTIMIZE TABLE t_alp_zstd FINAL;

SELECT
    name,
    'grows by 1% to 4%',
    data_compressed_bytes / (
        SELECT data_compressed_bytes FROM system.columns
        WHERE database = currentDatabase() AND table = 't_alp_zstd' AND name = 'counter_default_rule') BETWEEN 1.01 AND 1.04
FROM system.columns
WHERE database = currentDatabase() AND table = 't_alp_zstd' AND name IN ('counter', 'counter_default', 'counter_no_codec')
ORDER BY name;

SELECT
    'the memory does not grow',
    sumIf(data_compressed_bytes, name = 'memory') <= sumIf(data_compressed_bytes, name = 'memory_default_rule')
FROM system.columns
WHERE database = currentDatabase() AND table = 't_alp_zstd';

SELECT
    'wrong values',
    countIf(counter != round(1e9 + n * 1e5 + sipHash64(n::UInt64) % 10000000 / 100, 2)),
    countIf(counter_default != counter),
    countIf(counter_no_codec != counter),
    countIf(counter_default_rule != counter),
    countIf(memory != 4096 * (100000 + sipHash64(n::UInt64, 1) % 1000)),
    countIf(memory_default_rule != memory)
FROM t_alp_zstd;

DROP TABLE t_alp_zstd;
