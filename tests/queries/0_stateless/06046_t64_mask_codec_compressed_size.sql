-- Tags: no-random-merge-tree-settings
-- no-random-merge-tree-settings: random settings would change block sizes and break the alignment between MergeTree's writer and the aggregate's chunking.

-- The mask variants of `T64` do not store the bits that are the same in all values of a block, wherever they are,
-- while the min/max variants crop only the common high bits. Check the size on data with constant low bits, and that
-- `estimateCompressionRatio` (which uses `tryGetCompressedSize`) agrees with the on-disk size of the mask variants.

SET enable_t64_codec_mask_variants = 1;

DROP TABLE IF EXISTS t64_mask_size;

CREATE TABLE t64_mask_size
(
    n UInt64 CODEC(NONE),
    -- A compressed block has 8192 values: 13 bits of a counter above 12 zero bits. The min/max variants store 25 bits
    -- per value, the mask variants 13.
    shifted UInt64 CODEC(T64),
    shifted_byte_mask UInt64 CODEC(T64('byte_mask')),
    shifted_bit_mask UInt64 CODEC(T64('bit_mask')),
    -- A block with both negative and non-negative values stores one more bit per value, to tell them apart.
    shifted_signed Int64 CODEC(T64),
    shifted_signed_byte_mask Int64 CODEC(T64('byte_mask')),
    shifted_signed_bit_mask Int64 CODEC(T64('bit_mask')),
    -- Only negative values: the same 13 bits against 25.
    shifted_negative Int64 CODEC(T64),
    shifted_negative_byte_mask Int64 CODEC(T64('byte_mask')),
    shifted_negative_bit_mask Int64 CODEC(T64('bit_mask')),
    -- Whole numbers in a `Decimal`: the values are multiples of 10^4 = 2^4 * 625, so only 4 low bits are constant.
    amount Decimal64(4) CODEC(T64),
    amount_byte_mask Decimal64(4) CODEC(T64('byte_mask')),
    amount_bit_mask Decimal64(4) CODEC(T64('bit_mask')),
    -- Nothing to gain: the mask variants store the same 13 bits, and their header for a 64-bit type is 16 bytes larger.
    counter UInt64 CODEC(T64),
    counter_byte_mask UInt64 CODEC(T64('byte_mask')),
    counter_bit_mask UInt64 CODEC(T64('bit_mask'))
)
ENGINE = MergeTree ORDER BY n
SETTINGS min_bytes_for_wide_part = 0, min_compress_block_size = 0, max_compress_block_size = 65536;

INSERT INTO t64_mask_size
SELECT number,
    number * 4096 AS shifted, shifted, shifted,
    (toInt64(number) - 50000) * 4096 AS shifted_signed, shifted_signed, shifted_signed,
    (-1 - toInt64(number)) * 4096 AS shifted_negative, shifted_negative, shifted_negative,
    toDecimal64(number, 4) AS amount, amount, amount,
    number, number, number
FROM numbers(100000);

SELECT column, column_data_compressed_bytes
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't64_mask_size' AND active AND column != 'n'
ORDER BY column_position;

SELECT 'estimateCompressionRatio';

-- The aggregate function cuts its input into blocks of 65536 bytes, like the writer of the table did, but the blocks are
-- the same only if it gets the values in the order of the table, in one thread. A `SELECT` from the table does not
-- promise that: a thread can read the last, incomplete granule before a complete one. So the values are generated again.
WITH
    (
        SELECT [
            estimateCompressionRatio('T64(\'byte_mask\')', 65536)(shifted),
            estimateCompressionRatio('T64(\'bit_mask\')', 65536)(shifted),
            estimateCompressionRatio('T64(\'byte_mask\')', 65536)(shifted_signed),
            estimateCompressionRatio('T64(\'bit_mask\')', 65536)(shifted_signed),
            estimateCompressionRatio('T64(\'byte_mask\')', 65536)(shifted_negative),
            estimateCompressionRatio('T64(\'bit_mask\')', 65536)(shifted_negative),
            estimateCompressionRatio('T64(\'byte_mask\')', 65536)(amount),
            estimateCompressionRatio('T64(\'bit_mask\')', 65536)(amount),
            estimateCompressionRatio('T64(\'byte_mask\')', 65536)(counter),
            estimateCompressionRatio('T64(\'bit_mask\')', 65536)(counter)]
        FROM
        (
            SELECT
                number * 4096 AS shifted,
                (toInt64(number) - 50000) * 4096 AS shifted_signed,
                (-1 - toInt64(number)) * 4096 AS shifted_negative,
                toDecimal64(number, 4) AS amount,
                number AS counter
            FROM numbers(100000)
        )
    ) AS ratios
SELECT
    column,
    column_data_compressed_bytes AS on_disk_bytes,
    toUInt64(round(column_data_uncompressed_bytes / ratios[indexOf(
        ['shifted_byte_mask', 'shifted_bit_mask', 'shifted_signed_byte_mask', 'shifted_signed_bit_mask',
         'shifted_negative_byte_mask', 'shifted_negative_bit_mask',
         'amount_byte_mask', 'amount_bit_mask', 'counter_byte_mask', 'counter_bit_mask'], column)])) AS predicted_bytes,
    on_disk_bytes = predicted_bytes AS matches
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't64_mask_size' AND active AND column LIKE '%\_mask'
ORDER BY column_position
SETTINGS max_threads = 1;

SELECT 'round trip';

SELECT
    countIf(shifted != shifted_byte_mask OR shifted != shifted_bit_mask),
    countIf(shifted_signed != shifted_signed_byte_mask OR shifted_signed != shifted_signed_bit_mask),
    countIf(shifted_negative != shifted_negative_byte_mask OR shifted_negative != shifted_negative_bit_mask),
    countIf(amount != amount_byte_mask OR amount != amount_bit_mask),
    countIf(counter != counter_byte_mask OR counter != counter_bit_mask),
    countIf(shifted != n * 4096 OR shifted_signed != (toInt64(n) - 50000) * 4096 OR shifted_negative != (-1 - toInt64(n)) * 4096
        OR amount != toDecimal64(n, 4) OR counter != n)
FROM t64_mask_size;

DROP TABLE t64_mask_size;
