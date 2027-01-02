-- The rows of a range shorter than the pre-aggregated blocks of 64 rows are added one by one in order, so a sum of
-- floats gives 1. `arrayReduce` of the 32 elements adds them with the batch loop of `sum`, as `sum` of a column does,
-- in another order, and gives 2.
WITH arrayFlatten(arrayMap(i -> [1e20, 1., -1e20, 1.], range(8))) AS a
SELECT arrayReduceInRanges('sum', [(1, 32), (2, 31), (1, 4)], a), arrayReduce('sum', a);

-- Empty ranges, and ranges outside of the array.
SELECT arrayReduceInRanges('sum', [(1, 0), (5, 2), (-1, 1), (-10, 12)], [1, 2, 3]);

-- `Nullable` arguments and combinators.
SELECT arrayReduceInRanges('sum', [(1, 3), (2, 1), (3, 3)], [1, NULL, 3, 4, NULL]);
SELECT arrayReduceInRanges('sumOrNull', [(2, 1), (1, 3)], [1, NULL, 3]);
SELECT arrayReduceInRanges('groupArray', [(1, 3), (2, 0)], [1, NULL, 3]);
SELECT arrayReduceInRanges('sumIf', [(1, 4), (2, 2)], [1, 2, 3, 4], [1, 0, 1, 0]);
SELECT arrayReduceInRanges('sumForEach', [(1, 2), (2, 1)], [[1, 2], [3, 4, 5]]);
SELECT arrayMap(x -> finalizeAggregation(x), arrayReduceInRanges('sumState', [(1, 2), (2, 1)], [1.5, 2.5]));
SELECT arrayReduceInRanges('sum', [(1, 2), (2, 2)], [1::Variant(UInt8, Float64), 2.5::Variant(UInt8, Float64), NULL]) SETTINGS allow_suspicious_variant_types = 1;

-- Ranges longer than 64 rows, which also use the pre-aggregated states.
SELECT arrayReduceInRanges('sum', [(60, 10), (1, 130), (65, 64), (3, 1000), (129, 64)], range(200));
SELECT arrayMap(x -> (length(x), x[1], x[-1]), arrayReduceInRanges('groupArray', [(60, 10), (1, 130), (65, 64), (100, 101)], range(200)));
