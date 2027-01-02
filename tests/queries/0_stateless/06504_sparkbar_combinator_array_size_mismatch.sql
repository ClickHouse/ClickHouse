-- `-Sparkbar` reads the nested `-If` conditions under `-Array` while routing rows to buckets,
-- before `-Array` checks the sizes of its arrays: arrays of different sizes must be rejected before any element is read.

SELECT groupBitAndIfArraySparkbar(2, 0, 1)(number, [toUInt8(1), toUInt8(1), toUInt8(1)], CAST([], 'Array(UInt8)')) FROM numbers(2); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT groupBitAndIfArraySparkbar(2, 0, 1)(number, [toUInt8(1), toUInt8(1), toUInt8(1)], CAST([], 'Array(UInt8)')) FROM numbers(2) SETTINGS max_block_size = 1; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT number % 2 AS k, groupBitAndIfArraySparkbar(2, 0, 1)(intDiv(number, 2), [toUInt8(1), toUInt8(1)], [1]) FROM numbers(4) GROUP BY k; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }

-- The sizes of the second array of a row differ only from the second row.
SELECT groupBitAndIfArraySparkbar(2, 0, 1)(number, [toUInt8(1)], if(number = 0, [1], [1, 1])) FROM numbers(2); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }

-- Nested `-Array`.
SELECT groupBitAndIfArrayArraySparkbar(2, 0, 1)(number, [[toUInt8(1), toUInt8(1)]], [[1]]) FROM numbers(2); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }

-- Arrays of the same sizes still work.
SELECT groupBitAndIfArraySparkbar(2, 0, 1)(number, [toUInt8(1), toUInt8(1)], [number = 0, 1]) != '' FROM numbers(2);
SELECT groupBitAndIfArrayArraySparkbar(2, 0, 1)(number, [[toUInt8(1)]], [[1]]) != '' FROM numbers(2);
