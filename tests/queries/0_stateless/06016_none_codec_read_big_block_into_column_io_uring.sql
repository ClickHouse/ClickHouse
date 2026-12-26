-- Tags: linux, no-fasttest
-- Tag linux: io_uring needs USE_LIBURING, which is Linux-only.
-- Tag no-fasttest: the Fast test container's seccomp profile blocks io_uring.

-- The full and range reads of 05875_none_codec_read_big_block_into_column with local_filesystem_read_method = 'io_uring'.

SET enable_quantized_codec = 1;

DROP TABLE IF EXISTS t_none;
DROP TABLE IF EXISTS t_expected;

-- One block per granule for v, f, q and z (64 KiB <= granule < 1 MiB), eight granules per block for u.
CREATE TABLE t_none
(
    id UInt64,
    v Array(UInt32) CODEC(NONE),
    f FixedString(256) CODEC(NONE),
    u UInt64 CODEC(NONE),
    q Array(Float32) CODEC(Quantized('rabitq', 64)),
    z Array(UInt64) CODEC(LZ4)
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 1024, index_granularity_bytes = 10485760, min_compress_block_size = 65536, max_compress_block_size = 1048576,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO t_none
SELECT
    number,
    CAST(range(number % 300) AS Array(UInt32)),
    toFixedString(repeat(toString(number % 10), 256), 256),
    number * 3 + 1,
    arrayMap(i -> toFloat32((number * 7 + i) % 997), range(64)),
    arrayMap(i -> cityHash64(number, i), range(number % 100))
FROM numbers(10000);

OPTIMIZE TABLE t_none FINAL;

CREATE TABLE t_expected ENGINE = Memory AS
SELECT
    shape,
    (sum(cityHash64(CAST(range(number % 300) AS Array(UInt32)))),
     sum(cityHash64(toFixedString(repeat(toString(number % 10), 256), 256))),
     sum(number * 3 + 1),
     sum(cityHash64(arrayMap(i -> toFloat32((number * 7 + i) % 997), range(64)))),
     sum(cityHash64(arrayMap(i -> cityHash64(number, i), range(number % 100))))) AS h
FROM numbers(10000)
ARRAY JOIN
    [1, number BETWEEN 2001 AND 8500] AS in_shape,
    ['full', 'range'] AS shape
WHERE in_shape
GROUP BY shape;

SELECT 'full io_uring', (SELECT (sum(cityHash64(v)), sum(cityHash64(f)), sum(u), sum(cityHash64(q)), sum(cityHash64(z))) FROM t_none) = (SELECT h FROM t_expected WHERE shape = 'full')
SETTINGS local_filesystem_read_method = 'io_uring', max_read_buffer_size_local_fs = 4097,
    use_uncompressed_cache = 0, use_columns_cache = 0, use_page_cache_for_local_disks = 0, min_bytes_to_use_direct_io = 0, min_bytes_to_use_mmap_io = 0, local_filesystem_read_prefetch = 0;
SELECT 'range io_uring', (SELECT (sum(cityHash64(v)), sum(cityHash64(f)), sum(u), sum(cityHash64(q)), sum(cityHash64(z))) FROM t_none WHERE id BETWEEN 2001 AND 8500) = (SELECT h FROM t_expected WHERE shape = 'range')
SETTINGS local_filesystem_read_method = 'io_uring', max_read_buffer_size_local_fs = 131072,
    use_uncompressed_cache = 0, use_columns_cache = 0, use_page_cache_for_local_disks = 0, min_bytes_to_use_direct_io = 0, min_bytes_to_use_mmap_io = 0, local_filesystem_read_prefetch = 0;

DROP TABLE t_none;
DROP TABLE t_expected;
