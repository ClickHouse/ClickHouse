-- `-Distinct` keeps the `Variant` value until after deduplication. The adapters below it must
-- expose the nested `-If` condition so the empty `groupBitAnd` state (255) does not set the scale.
SELECT
    groupBitAndIfOrDefaultDistinctSparkbar(3, 0, 2)(number, toUInt8(1)::Variant(UInt8), number != 1),
    groupBitAndIfOrDefaultDistinctSparkbar(3, 0, 2)(number, toUInt8(1)::Nullable(UInt8), number != 1)
FROM numbers(3);

SELECT
    groupBitAndIfOrDefaultDistinctSparkbar(3, 0, 2)(number, toUInt8(1)::Variant(UInt8), number != 1),
    groupBitAndIfOrDefaultDistinctSparkbar(3, 0, 2)(number, toUInt8(1)::Nullable(UInt8), number != 1)
FROM numbers(3)
SETTINGS max_block_size = 1;

SELECT
    groupBitAndIfOrDefaultDistinctSparkbarMerge(3, 0, 2)(v),
    groupBitAndIfOrDefaultDistinctSparkbarMerge(3, 0, 2)(n)
FROM
(
    SELECT
        groupBitAndIfOrDefaultDistinctSparkbarState(3, 0, 2)(number, toUInt8(1)::Variant(UInt8), number != 1) AS v,
        groupBitAndIfOrDefaultDistinctSparkbarState(3, 0, 2)(number, toUInt8(1)::Nullable(UInt8), number != 1) AS n
    FROM numbers(3)
    GROUP BY number % 2
);
