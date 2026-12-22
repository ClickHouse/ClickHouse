-- The `LZ4` codec compresses with the compressor of ClickHouse, or with the lz4 library if `use_lz4_library_compression` is set.
-- Both write the same format, so the data of each one must be read by both decoders
-- (the one of ClickHouse, and the one of the lz4 library with `use_lz4_library_decompression`).

SET use_uncompressed_cache = 0, use_columns_cache = 0;
-- The sizes are checked below, and they depend on the size of the blocks.
SET min_compress_block_size = 65536, max_compress_block_size = 1048576;

SELECT value, default FROM system.settings WHERE name = 'use_lz4_library_compression';

DROP TABLE IF EXISTS lz4_compressor_own;
DROP TABLE IF EXISTS lz4_compressor_library;
DROP VIEW IF EXISTS lz4_compressor_data;

-- Data of different kinds: runs, short periods, incompressible, text with repeats near and far, numbers.
CREATE VIEW lz4_compressor_data AS
SELECT
    number AS id,
    intDiv(number, 12500) AS runs,
    cityHash64(number, 1) AS random,
    toUInt8(number % 3) AS low,
    number * 3 AS delta,
    concat('https://example.com/catalog/', toString(number % 1000), '/item?id=', toString(number), '&ref=search') AS text,
    arrayStringConcat(arrayMap(i -> ['alpha', 'beta', 'gamma', 'delta', 'epsilon', 'zeta', 'eta', 'theta'][cityHash64(number, i) % 8 + 1], range(12)), ' ') AS words,
    arrayMap(i -> toUInt32(number + i * i), range(number % 20)) AS numbers,
    number / 7 AS fraction,
    toString(number % 5) AS category,
    if(number % 7 = 0, NULL, number) AS optional,
    concat(repeat('abcdef', 20), toString(number)) AS hc
FROM numbers(50000);

CREATE TABLE lz4_compressor_own
(
    id UInt64 CODEC(LZ4),
    runs UInt64 CODEC(LZ4),
    random UInt64 CODEC(LZ4),
    low UInt8 CODEC(LZ4),
    delta UInt64 CODEC(Delta, LZ4),
    text String CODEC(LZ4),
    words String CODEC(LZ4),
    numbers Array(UInt32) CODEC(LZ4),
    fraction Float64 CODEC(LZ4),
    category LowCardinality(String) CODEC(LZ4),
    optional Nullable(UInt64) CODEC(LZ4),
    hc String CODEC(LZ4HC)
)
ENGINE = MergeTree ORDER BY id
-- The sizes of the columns are checked below: no sparse serialization, where a column of runs is almost nothing before the compression.
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1;

CREATE TABLE lz4_compressor_library AS lz4_compressor_own;

-- Two parts in every table, to merge them later.
INSERT INTO lz4_compressor_own SELECT * FROM lz4_compressor_data WHERE id < 30000 SETTINGS use_lz4_library_compression = 0;
INSERT INTO lz4_compressor_own SELECT * FROM lz4_compressor_data WHERE id >= 30000 SETTINGS use_lz4_library_compression = 0;
INSERT INTO lz4_compressor_library SELECT * FROM lz4_compressor_data WHERE id < 30000 SETTINGS use_lz4_library_compression = 1;
INSERT INTO lz4_compressor_library SELECT * FROM lz4_compressor_data WHERE id >= 30000 SETTINGS use_lz4_library_compression = 1;

CREATE TEMPORARY TABLE lz4_compressor_expected ENGINE = Memory AS
SELECT sum(cityHash64(id, runs, random, low, delta, text, words, numbers, fraction, category, ifNull(optional, 0), hc)) AS hash
FROM lz4_compressor_data;

SELECT 'own compressor, own decoder', sum(cityHash64(id, runs, random, low, delta, text, words, numbers, fraction, category, ifNull(optional, 0), hc)) = (SELECT hash FROM lz4_compressor_expected)
FROM lz4_compressor_own SETTINGS use_lz4_library_decompression = 0;

SELECT 'own compressor, library decoder', sum(cityHash64(id, runs, random, low, delta, text, words, numbers, fraction, category, ifNull(optional, 0), hc)) = (SELECT hash FROM lz4_compressor_expected)
FROM lz4_compressor_own SETTINGS use_lz4_library_decompression = 1;

SELECT 'library compressor, own decoder', sum(cityHash64(id, runs, random, low, delta, text, words, numbers, fraction, category, ifNull(optional, 0), hc)) = (SELECT hash FROM lz4_compressor_expected)
FROM lz4_compressor_library SETTINGS use_lz4_library_decompression = 0;

SELECT 'library compressor, library decoder', sum(cityHash64(id, runs, random, low, delta, text, words, numbers, fraction, category, ifNull(optional, 0), hc)) = (SELECT hash FROM lz4_compressor_expected)
FROM lz4_compressor_library SETTINGS use_lz4_library_decompression = 1;

-- An `INSERT SELECT` compresses in the context of the query: it reads the parts of one compressor and writes with the other one.
-- It runs before the merge below, which rewrites `lz4_compressor_library` with the server's compressor.
DROP TABLE IF EXISTS lz4_compressor_rewritten_own;
DROP TABLE IF EXISTS lz4_compressor_rewritten_library;
CREATE TABLE lz4_compressor_rewritten_own AS lz4_compressor_own;
CREATE TABLE lz4_compressor_rewritten_library AS lz4_compressor_own;
INSERT INTO lz4_compressor_rewritten_own SELECT * FROM lz4_compressor_own SETTINGS use_lz4_library_compression = 1;
INSERT INTO lz4_compressor_rewritten_library SELECT * FROM lz4_compressor_library SETTINGS use_lz4_library_compression = 0;

-- A merge runs in a context made from the background context of the server, not in the context of the `OPTIMIZE` query,
-- so it compresses with the server's setting (ClickHouse's compressor by default) whatever the query sets.
-- Here it reads the parts written by the library compressor.
OPTIMIZE TABLE lz4_compressor_library FINAL;

SELECT 'after merge, own decoder', sum(cityHash64(id, runs, random, low, delta, text, words, numbers, fraction, category, ifNull(optional, 0), hc)) = (SELECT hash FROM lz4_compressor_expected)
FROM lz4_compressor_library SETTINGS use_lz4_library_decompression = 0;

SELECT 'after merge, library decoder', sum(cityHash64(id, runs, random, low, delta, text, words, numbers, fraction, category, ifNull(optional, 0), hc)) = (SELECT hash FROM lz4_compressor_expected)
FROM lz4_compressor_library SETTINGS use_lz4_library_decompression = 1;

SELECT 'own compressor rewritten by library compressor, own decoder', sum(cityHash64(id, runs, random, low, delta, text, words, numbers, fraction, category, ifNull(optional, 0), hc)) = (SELECT hash FROM lz4_compressor_expected)
FROM lz4_compressor_rewritten_own SETTINGS use_lz4_library_decompression = 0;

SELECT 'own compressor rewritten by library compressor, library decoder', sum(cityHash64(id, runs, random, low, delta, text, words, numbers, fraction, category, ifNull(optional, 0), hc)) = (SELECT hash FROM lz4_compressor_expected)
FROM lz4_compressor_rewritten_own SETTINGS use_lz4_library_decompression = 1;

SELECT 'library compressor rewritten by own compressor, own decoder', sum(cityHash64(id, runs, random, low, delta, text, words, numbers, fraction, category, ifNull(optional, 0), hc)) = (SELECT hash FROM lz4_compressor_expected)
FROM lz4_compressor_rewritten_library SETTINGS use_lz4_library_decompression = 0;

SELECT 'library compressor rewritten by own compressor, library decoder', sum(cityHash64(id, runs, random, low, delta, text, words, numbers, fraction, category, ifNull(optional, 0), hc)) = (SELECT hash FROM lz4_compressor_expected)
FROM lz4_compressor_rewritten_library SETTINGS use_lz4_library_decompression = 1;

DROP TABLE lz4_compressor_rewritten_own;
DROP TABLE lz4_compressor_rewritten_library;

-- The data must compress: a compressor that finds no matches still gives correct data.
-- The margins are wide: the exact sizes belong to the compressor and may change.
DROP TABLE lz4_compressor_own;
CREATE TABLE lz4_compressor_own AS lz4_compressor_library;
INSERT INTO lz4_compressor_own SELECT * FROM lz4_compressor_data SETTINGS use_lz4_library_compression = 0;

SELECT
    name,
    multiIf(
        name = 'runs', data_compressed_bytes < data_uncompressed_bytes / 50,
        name = 'random', data_compressed_bytes < data_uncompressed_bytes * 1.02,
        name = 'low', data_compressed_bytes < data_uncompressed_bytes / 20,
        name = 'text', data_compressed_bytes < data_uncompressed_bytes * 0.5,
        name = 'words', data_compressed_bytes < data_uncompressed_bytes * 0.7,
        name = 'hc', data_compressed_bytes < data_uncompressed_bytes * 0.1,
        data_compressed_bytes < data_uncompressed_bytes * 1.02) AS compresses
FROM system.columns
WHERE database = currentDatabase() AND table = 'lz4_compressor_own'
ORDER BY name;

DROP TABLE lz4_compressor_own;
DROP TABLE lz4_compressor_library;
DROP VIEW lz4_compressor_data;

-- Periodic data with runs of equal bytes, such as the output of `T64` on consecutive numbers. A compressor with one position
-- per hash gets chains of short matches on it, and this one has a remedy for that: without it these columns were
-- 1.15 to 1.4 times larger than with the library. Blocks of two sizes: the search is different for small and for large data.
DROP TABLE IF EXISTS lz4_compressor_periodic_own;
DROP TABLE IF EXISTS lz4_compressor_periodic_library;

CREATE TABLE lz4_compressor_periodic_own
(
    id UInt64 CODEC(NONE),
    small_blocks UInt64 CODEC(T64, LZ4) SETTINGS (min_compress_block_size = 65536, max_compress_block_size = 65536),
    large_blocks UInt64 CODEC(T64, LZ4) SETTINGS (min_compress_block_size = 1048576, max_compress_block_size = 1048576)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1;

CREATE TABLE lz4_compressor_periodic_library AS lz4_compressor_periodic_own;

INSERT INTO lz4_compressor_periodic_own SELECT number, number, number FROM numbers(500000) SETTINGS use_lz4_library_compression = 0;
INSERT INTO lz4_compressor_periodic_library SELECT number, number, number FROM numbers(500000) SETTINGS use_lz4_library_compression = 1;

SELECT sum(small_blocks), sum(large_blocks) FROM lz4_compressor_periodic_own;

SELECT own.name, own.data_compressed_bytes > 0, own.data_compressed_bytes < library.data_compressed_bytes * 1.1
FROM system.columns AS own
INNER JOIN system.columns AS library ON own.name = library.name
WHERE own.database = currentDatabase() AND own.table = 'lz4_compressor_periodic_own'
    AND library.database = currentDatabase() AND library.table = 'lz4_compressor_periodic_library'
    AND own.name != 'id'
ORDER BY own.name;

DROP TABLE lz4_compressor_periodic_own;
DROP TABLE lz4_compressor_periodic_library;
