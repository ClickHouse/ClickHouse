-- On ARM, a full 64-value block of the `T64` byte variant with more than eight varying bits is decoded straight from its
-- stored byte rows. Check the round trip for every number of varying bits of the 2, 4 and 8 byte integer types, with
-- constant high bits above the varying ones and with signed ranges around zero, in parts of three full blocks and a tail.

SET enable_t64_codec_mask_variants = 1;

DROP TABLE IF EXISTS t64_wide;

CREATE TABLE t64_wide
(
    w UInt8,
    u16 UInt16 CODEC(NONE), u16_t64 UInt16 CODEC(T64), u16_mask UInt16 CODEC(T64('byte_mask')),
    i16 Int16 CODEC(NONE), i16_t64 Int16 CODEC(T64), i16_mask Int16 CODEC(T64('byte_mask')),
    u32 UInt32 CODEC(NONE), u32_t64 UInt32 CODEC(T64), u32_mask UInt32 CODEC(T64('byte_mask')),
    i32 Int32 CODEC(NONE), i32_t64 Int32 CODEC(T64), i32_mask Int32 CODEC(T64('byte_mask')),
    u64 UInt64 CODEC(NONE), u64_t64 UInt64 CODEC(T64), u64_mask UInt64 CODEC(T64('byte_mask')),
    i64 Int64 CODEC(NONE), i64_t64 Int64 CODEC(T64), i64_mask Int64 CODEC(T64('byte_mask'))
)
ENGINE = MergeTree ORDER BY tuple();

SYSTEM STOP MERGES t64_wide;

-- One part of 200 rows for each `w` in 9..64. A column of `B` bits has `least(w, B)` varying bits, both extremes of them
-- in every part. Unsigned values keep constant bits above them, signed values span the range around zero.
INSERT INTO t64_wide
SELECT w, u16, u16, u16, i16, i16, i16, u32, u32, u32, i32, i32, i32, u64, u64, u64, i64, i64, i64
FROM
(
    SELECT
        w,
        toUInt16(bitOr(bitAnd(0xA5A5A5A5A5A5A5A5, bitNot(m16)), multiIf(i = 0, 0, i = 1, m16, bitAnd(h, m16)))) AS u16,
        toUInt32(bitOr(bitAnd(0xA5A5A5A5A5A5A5A5, bitNot(m32)), multiIf(i = 0, 0, i = 1, m32, bitAnd(h, m32)))) AS u32,
        toUInt64(bitOr(bitAnd(0xA5A5A5A5A5A5A5A5, bitNot(m64)), multiIf(i = 0, 0, i = 1, m64, bitAnd(h, m64)))) AS u64,
        toInt16(bitShiftRight(bitShiftLeft(toInt64(multiIf(i = 0, s16, i = 1, bitShiftRight(m16, 1), bitAnd(h, m16))), toUInt8(64 - b16)), toUInt8(64 - b16))) AS i16,
        toInt32(bitShiftRight(bitShiftLeft(toInt64(multiIf(i = 0, s32, i = 1, bitShiftRight(m32, 1), bitAnd(h, m32))), toUInt8(64 - b32)), toUInt8(64 - b32))) AS i32,
        toInt64(bitShiftRight(bitShiftLeft(toInt64(multiIf(i = 0, s64, i = 1, bitShiftRight(m64, 1), bitAnd(h, m64))), toUInt8(64 - b64)), toUInt8(64 - b64))) AS i64
    FROM
    (
        SELECT
            toUInt8(9 + intDiv(number, 200)) AS w,
            number % 200 AS i,
            sipHash64(number) AS h,
            toUInt8(least(w, 16)) AS b16,
            toUInt8(least(w, 32)) AS b32,
            toUInt8(least(w, 64)) AS b64,
            bitShiftRight(toUInt64(18446744073709551615), toUInt8(64 - b16)) AS m16,
            bitShiftRight(toUInt64(18446744073709551615), toUInt8(64 - b32)) AS m32,
            bitShiftRight(toUInt64(18446744073709551615), toUInt8(64 - b64)) AS m64,
            bitShiftLeft(toUInt64(1), toUInt8(b16 - 1)) AS s16,
            bitShiftLeft(toUInt64(1), toUInt8(b32 - 1)) AS s32,
            bitShiftLeft(toUInt64(1), toUInt8(b64 - 1)) AS s64
        FROM numbers(56 * 200)
    )
)
SETTINGS max_block_size = 200, max_insert_block_size = 200, min_insert_block_size_rows = 200, min_insert_block_size_bytes = 0,
    max_insert_threads = 1, max_threads = 1;

SELECT
    countIf(u16_t64 != u16 OR u16_mask != u16 OR i16_t64 != i16 OR i16_mask != i16
        OR u32_t64 != u32 OR u32_mask != u32 OR i32_t64 != i32 OR i32_mask != i32
        OR u64_t64 != u64 OR u64_mask != u64 OR i64_t64 != i64 OR i64_mask != i64) AS mismatches,
    count(),
    uniqExact(_part)
FROM t64_wide;

-- Every part holds one width.
SELECT count() FROM (SELECT _part, uniqExact(w) AS widths, count() AS rows FROM t64_wide GROUP BY _part) WHERE widths != 1 OR rows != 200;

DROP TABLE t64_wide;
