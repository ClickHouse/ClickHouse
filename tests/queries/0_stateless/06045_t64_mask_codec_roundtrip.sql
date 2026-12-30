-- The `byte_mask` and `bit_mask` variants of the `T64` codec store only the bits that differ between the values of a block,
-- wherever in the value they are (separately for the non-negative and for the negative values of a signed type).
-- Check that every bit pattern survives a round trip, for every type width and for blocks with and without a partial 64-value tail.

DROP TABLE IF EXISTS t64_mask;
DROP TABLE IF EXISTS t64_mask_plain;

-- The variants are experimental.
SET enable_t64_codec_mask_variants = 0;
CREATE TABLE t64_mask (x UInt64 CODEC(T64('byte_mask'))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t64_mask (x UInt64 CODEC(T64('bit_mask'))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t64_mask (x UInt64 CODEC(T64('BIT_MASK'), ZSTD)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }
SET enable_t64_codec_mask_variants = 1;

-- A row is a block of `len` values of one pattern. The codec of an array column compresses its elements, and a compact part
-- with `index_granularity = 1` writes a compressed block for every row of a column. So the codec gets the values of one
-- pattern, `len` of them at once, and all the blocks are in one part.
CREATE TABLE t64_mask
(
    pattern LowCardinality(String),
    len UInt16,
    i8_byte Array(Int8) CODEC(T64('byte_mask')),
    i8_bit Array(Int8) CODEC(T64('bit_mask')),
    i16_byte Array(Int16) CODEC(T64('byte_mask')),
    i16_bit Array(Int16) CODEC(T64('bit_mask')),
    i32_byte Array(Int32) CODEC(T64('byte_mask')),
    i32_bit Array(Int32) CODEC(T64('bit_mask')),
    i64_byte Array(Int64) CODEC(T64('byte_mask')),
    i64_bit Array(Int64) CODEC(T64('bit_mask')),
    u8_byte Array(UInt8) CODEC(T64('byte_mask')),
    u8_bit Array(UInt8) CODEC(T64('bit_mask')),
    u16_byte Array(UInt16) CODEC(T64('byte_mask')),
    u16_bit Array(UInt16) CODEC(T64('bit_mask')),
    u32_byte Array(UInt32) CODEC(T64('byte_mask')),
    u32_bit Array(UInt32) CODEC(T64('bit_mask')),
    u64_byte Array(UInt64) CODEC(T64('byte_mask')),
    u64_bit Array(UInt64) CODEC(T64('bit_mask')),
    date_byte Array(Date) CODEC(T64('byte_mask')),
    datetime_bit Array(DateTime('UTC')) CODEC(T64('bit_mask')),
    decimal32_byte Array(Decimal32(4)) CODEC(T64('byte_mask')),
    decimal64_bit Array(Decimal64(6)) CODEC(T64('bit_mask')),
    -- The codec is a preprocessor: it is normally followed by a general-purpose codec.
    i64_byte_lz4 Array(Int64) CODEC(T64('byte_mask'), LZ4),
    i64_bit_zstd Array(Int64) CODEC(T64('bit_mask'), ZSTD)
)
ENGINE = MergeTree
ORDER BY (pattern, len)
SETTINGS index_granularity = 1, min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000000,
    ratio_of_defaults_for_sparse_serialization = 1.0;

SELECT name, compression_codec FROM system.columns
WHERE database = currentDatabase() AND table = 't64_mask' AND name IN ('i64_byte', 'u8_bit', 'i64_bit_zstd') ORDER BY name;

-- Uncompressed twin of the table above.
CREATE TABLE t64_mask_plain AS t64_mask ENGINE = Memory;

INSERT INTO t64_mask_plain
WITH
    arrayMap(n -> multiIf(
        pattern = 'zero', toInt64(0),
        pattern = 'constant positive', toInt64(81985529216486895),
        pattern = 'constant negative', toInt64(-81985529216486895),
        pattern = 'sequence', toInt64(n),
        pattern = 'sequence * 1024', toInt64(n) * 1024,
        pattern = 'sequence * 1000', toInt64(n) * 1000,
        pattern = 'negative sequence', -1 - toInt64(n),
        pattern = 'negative sequence * 1024', (-1 - toInt64(n)) * 1024,
        pattern = 'both signs', toInt64(n) - intDiv(len, 2),
        pattern = 'both signs * 256', (toInt64(n) - intDiv(len, 2)) * 256,
        pattern = 'random', reinterpretAsInt64(intHash64(n)),
        pattern = 'random non-negative', reinterpretAsInt64(bitAnd(intHash64(n), 0x7FFFFFFFFFFFFFFF)),
        pattern = 'random negative', reinterpretAsInt64(bitOr(intHash64(n), 0x8000000000000000)),
        pattern = 'bits in the middle', reinterpretAsInt64(bitAnd(intHash64(n), 0x00F0000FF0000F00)),
        pattern = 'bits in the middle and constant bits', reinterpretAsInt64(bitOr(bitAnd(intHash64(n), 0x00F0000FF0000F00), 0x0100100000010001)),
        pattern = 'bits in the middle, both signs', reinterpretAsInt64(bitAnd(intHash64(n), 0x80F0000FF0000F00)),
        pattern = 'one bit', reinterpretAsInt64(bitShiftLeft(toUInt64(1), n % 64)),
        pattern = 'extremes', if(n % 2 = 0, toInt64(-9223372036854775808), toInt64(9223372036854775807)),
        pattern = 'zero and minus one', if(n % 2 = 0, toInt64(0), toInt64(-1)),
        toInt64(0)), range(len)) AS v,
    arrayMap(x -> reinterpretAsUInt64(x), v) AS u
SELECT pattern, len,
    v, v, v, v, v, v, v, v,
    u, u, u, u, u, u, u, u,
    arrayMap(x -> toDate(toUInt16(x)), u), arrayMap(x -> toDateTime(toUInt32(x), 'UTC'), u),
    arrayMap(x -> toDecimal32(toInt32(x) % 100000, 4), v), arrayMap(x -> toDecimal64(x % 1000000000000, 6), v),
    v, v
FROM
(
    SELECT
        arrayJoin(['zero', 'constant positive', 'constant negative', 'sequence', 'sequence * 1024', 'sequence * 1000',
            'negative sequence', 'negative sequence * 1024', 'both signs', 'both signs * 256', 'random', 'random non-negative',
            'random negative', 'bits in the middle', 'bits in the middle and constant bits', 'bits in the middle, both signs',
            'one bit', 'extremes', 'zero and minus one']) AS pattern,
        arrayJoin([1, 63, 64, 65, 1000]) AS len
);

INSERT INTO t64_mask SELECT * FROM t64_mask_plain;

SELECT sum(length(i64_byte)), count() FROM t64_mask;
SELECT count() FROM (SELECT * FROM t64_mask EXCEPT SELECT * FROM t64_mask_plain);
SELECT count() FROM (SELECT * FROM t64_mask_plain EXCEPT SELECT * FROM t64_mask);

-- The values of the narrow columns are the low bits of the 64-bit ones, so the patterns are not degenerate there.
SELECT pattern, length(arrayDistinct(i8_byte)), length(arrayDistinct(u16_bit)), length(arrayDistinct(i32_byte)), length(arrayDistinct(u64_bit)),
    arrayMin(i64_byte) < 0, arrayMax(i64_byte) >= 0
FROM t64_mask WHERE len = 1000 ORDER BY pattern;

DROP TABLE t64_mask;
DROP TABLE t64_mask_plain;
