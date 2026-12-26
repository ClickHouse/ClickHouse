-- A row rejected by a nested `-If` does not occupy its bucket even when `-If` is under `-ArgMin` / `-ArgMax`
-- or when there are several nested `-If`s: the untouched `groupBitAnd` state (255) must not be rendered or change the scale.
SELECT concat('[', groupBitAndIfArgMinSparkbar(3, 0, 2)(number, toUInt8(1), number != 1, toUInt8(0)), ']') FROM numbers(3);
SELECT concat('[', groupBitAndIfArgMaxSparkbar(3, 0, 2)(number, toUInt8(1), number != 1, toUInt8(0)), ']') FROM numbers(3);
SELECT concat('[', groupBitAndIfArgMinSparkbar(3, 0, 2)(number, toUInt8(1), number != 1, toUInt8(0)), ']') FROM numbers(3) SETTINGS max_block_size = 1;
SELECT concat('[', groupBitAndIfDistinctIfSparkbar(3, 0, 2)(number, toUInt8(1), number != 1, number != 100), ']') FROM numbers(3);
SELECT concat('[', groupBitAndIfDistinctIfSparkbar(3, 0, 2)(number, toUInt8(1), number != 1, number != 100), ']') FROM numbers(3) SETTINGS max_block_size = 1;
-- The outer of the two conditions rejects the row.
SELECT concat('[', groupBitAndIfDistinctIfSparkbar(3, 0, 2)(number, toUInt8(1), number != 100, number != 1), ']') FROM numbers(3);
SELECT number % 2 AS k, concat('[', groupBitAndIfArgMinSparkbar(3, 0, 2)(number % 3, toUInt8(1), number % 3 != 1, toUInt8(0)), ']') FROM numbers(6) GROUP BY k ORDER BY k;
-- The rejected rows still reach `-ArgMin`: the row with the smaller key resets the nested state, as without `-Sparkbar`.
SELECT groupBitAndIfArgMin(x, c, k) FROM values('x UInt8, c UInt8, k UInt8', (1, 1, 1), (3, 0, 0));
SELECT concat('[', groupBitAndIfArgMinSparkbar(2, 0, 1)(0, x, c, k), ']') FROM values('x UInt8, c UInt8, k UInt8', (1, 1, 1), (3, 0, 0));
