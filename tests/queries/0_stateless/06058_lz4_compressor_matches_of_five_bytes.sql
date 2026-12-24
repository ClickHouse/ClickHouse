-- Columns whose only matches are five bytes long: a character and five digits, where the last digit changes;
-- numbers of four bytes stored in eight. A compressor that looks for matches by a hash of six bytes finds none
-- of them in a large block: the first column was not compressed at all, and the second one was 1.27 times larger
-- than with the lz4 library.

-- The sizes are checked below, and they depend on the size of the blocks.
SET min_compress_block_size = 65536, max_compress_block_size = 1048576;

DROP TABLE IF EXISTS lz4_five_bytes_own;
DROP TABLE IF EXISTS lz4_five_bytes_library;

CREATE TABLE lz4_five_bytes_own
(
    id UInt64 CODEC(NONE),
    digits FixedString(6) CODEC(LZ4),
    numbers UInt64 CODEC(LZ4)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1;

CREATE TABLE lz4_five_bytes_library AS lz4_five_bytes_own;

INSERT INTO lz4_five_bytes_own
SELECT number, concat('#', toString(10000 + number % 90000)), intHash32(number) FROM numbers(300000)
SETTINGS use_lz4_library_compression = 0;

INSERT INTO lz4_five_bytes_library
SELECT number, concat('#', toString(10000 + number % 90000)), intHash32(number) FROM numbers(300000)
SETTINGS use_lz4_library_compression = 1;

SELECT sum(cityHash64(digits, numbers)) = (SELECT sum(cityHash64(toFixedString(concat('#', toString(10000 + number % 90000)), 6), toUInt64(intHash32(number)))) FROM numbers(300000))
FROM lz4_five_bytes_own;

-- The data is compressed, and not much worse than with the library.
SELECT
    own.name,
    own.data_compressed_bytes < own.data_uncompressed_bytes * 0.85,
    own.data_compressed_bytes < library.data_compressed_bytes * 1.1
FROM system.columns AS own
INNER JOIN system.columns AS library ON own.name = library.name
WHERE own.database = currentDatabase() AND own.table = 'lz4_five_bytes_own'
    AND library.database = currentDatabase() AND library.table = 'lz4_five_bytes_library'
    AND own.name != 'id'
ORDER BY own.name;

DROP TABLE lz4_five_bytes_own;
DROP TABLE lz4_five_bytes_library;
