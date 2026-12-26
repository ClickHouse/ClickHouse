-- A row rejected by a nested `-If` does not occupy its bucket even when `-If` is under `-Distinct`, `-OrDefault`
-- or `-OrNull`: the untouched `groupBitAnd` state (255) must not be rendered or change the scale.
SELECT concat('[', groupBitAndIfDistinctSparkbar(3, 0, 2)(number, toUInt8(1), number != 1), ']') FROM numbers(3);
SELECT concat('[', groupBitAndIfDistinctSparkbar(3, 0, 2)(number, toUInt8(1), number != 1), ']') FROM numbers(3) SETTINGS max_block_size = 1;
SELECT concat('[', groupBitAndIfOrDefaultSparkbar(3, 0, 2)(number, toUInt8(1), number != 1), ']') FROM numbers(3);
SELECT concat('[', groupBitAndIfOrNullSparkbar(3, 0, 2)(number, toUInt8(1), number != 1), ']') FROM numbers(3);
SELECT concat('[', groupBitAndIfDistinctOrDefaultSparkbar(3, 0, 2)(number, toUInt8(1), number != 1), ']') FROM numbers(3);
SELECT number % 2 AS k, concat('[', groupBitAndIfDistinctSparkbar(3, 0, 2)(number % 3, toUInt8(1), number % 3 != 1), ']') FROM numbers(6) GROUP BY k ORDER BY k;
-- A condition that rejects every row gives the empty sparkbar.
SELECT concat('[', groupBitAndIfDistinctSparkbar(3, 0, 2)(number, toUInt8(1), number = 100), ']') FROM numbers(3);
