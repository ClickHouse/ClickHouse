DROP TABLE IF EXISTS alp_rd_full_dictionary;

CREATE TABLE alp_rd_full_dictionary
(
    i UInt32,
    f64 Float64,
    f64_rd Float64 DEFAULT f64 CODEC(ALP(RD)),
    f32 Float32,
    f32_rd Float32 DEFAULT f32 CODEC(ALP(RD))
)
ENGINE = MergeTree ORDER BY i;

INSERT INTO alp_rd_full_dictionary (i, f64, f32)
WITH
    sipHash64(number) AS h,
    number % 100 = 99 AS rare,
    bitShiftRight(h, 56) % 8 + 1 AS pick,
    [0x3FF0, 0x4000, 0x4010, 0x4020, 0xBFF0, 0xC000, 0xC010, 0xC020][pick] AS left64,
    [0x3F80, 0x4000, 0x4080, 0x4100, 0xBF80, 0xC000, 0xC080, 0xC100][pick] AS left32
SELECT
    number,
    reinterpretAsFloat64(bitOr(bitShiftLeft(toUInt64(if(rare, 0x7FF0, left64)), 48), bitAnd(h, 0xFFFFFFFFFFFF))),
    reinterpretAsFloat32(bitOr(bitShiftLeft(toUInt32(if(rare, 0x7F80, left32)), 16), toUInt32(bitAnd(h, 0xFFFF))))
FROM numbers(10000);

SELECT
    count(),
    countIf(reinterpretAsUInt64(f64) != reinterpretAsUInt64(f64_rd)),
    countIf(reinterpretAsUInt32(f32) != reinterpretAsUInt32(f32_rd))
FROM alp_rd_full_dictionary;

DROP TABLE alp_rd_full_dictionary;
