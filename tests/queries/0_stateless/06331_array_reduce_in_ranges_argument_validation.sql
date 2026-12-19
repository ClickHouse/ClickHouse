-- The checks that `arrayReduceInRanges` runs while it resolves the aggregate function from its arguments.
-- Expected behaviour: the declared signature of the function, `getSignatureString()` in
-- `src/Functions/array/arrayReduceInRanges.cpp`, which is
-- `(const a String, Array(Tuple(UInt, UInt)), Array(T1 : Any), ...)`, and the `FunctionDocumentation`
-- block of `REGISTER_FUNCTION(ArrayReduceInRanges)` (the source of the function reference entry):
-- the first argument is a constant string with the name of an aggregate function, the second one is an
-- array of `(index, length)` tuples with an integer index and an unsigned length, and every further
-- argument is an array that the aggregate function is applied to.

-- A call that matches the signature. `sum` over `arraySlice([10, 20, 30, 40, 50], 1, 3)`.
SELECT arrayReduceInRanges('sum', [(1, 3)], [10, 20, 30, 40, 50]);

-- The second argument is not an array of ranges.
SELECT arrayReduceInRanges('sum', 1, [10, 20, 30]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT arrayReduceInRanges('sum', map(1, 2), [10, 20, 30]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- The elements of the second argument are not tuples of two members.
SELECT arrayReduceInRanges('sum', [1, 2], [10, 20, 30]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT arrayReduceInRanges('sum', [(1, 2, 3)], [10, 20, 30]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- The index of a range is not a native integer.
SELECT arrayReduceInRanges('sum', [(1.5, 2)], [10, 20, 30]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT arrayReduceInRanges('sum', [(toDecimal32(1, 2), 2)], [10, 20, 30]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- The length of a range is not a native unsigned integer.
SELECT arrayReduceInRanges('sum', [(1, -2)], [10, 20, 30]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT arrayReduceInRanges('sum', [(1, 2.5)], [10, 20, 30]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- An argument of the aggregate function is not an array.
SELECT arrayReduceInRanges('sum', [(1, 2)], 5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT arrayReduceInRanges('sumIf', [(1, 2)], [10, 20, 30], 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- The name of the aggregate function is empty.
SELECT arrayReduceInRanges('', [(1, 2)], [10, 20, 30]); -- { serverError BAD_ARGUMENTS }

-- A stored default expression is resolved again by an unrelated `ALTER` and by `ATTACH`. It is analysed as a
-- stored definition, so its aggregate function is not checked against the settings of that query
-- (`Context::shouldCheckAggregateFunctionsAgainstSettings`), and the stored default stays usable.
-- `estimateCompressionRatio` is the aggregate function that implements `checkAllowedBySettings`: with
-- `enable_wallaby_codec = 0` a freshly defined one is rejected, see
-- `06017_estimate_compression_ratio_codec_enable_settings`, so the cases below fail if the stored default is
-- revalidated against the settings of the query.
DROP TABLE IF EXISTS t_array_reduce_in_ranges_default;
SET enable_wallaby_codec = 1;
CREATE TABLE t_array_reduce_in_ranges_default
(
    x Float64,
    ratios Array(Float64) DEFAULT arrayReduceInRanges('estimateCompressionRatio(\'Wallaby\')', [(1, 2), (2, 2)], [x, x + 1, x + 2])
)
ENGINE = MergeTree ORDER BY x;
INSERT INTO t_array_reduce_in_ranges_default (x) VALUES (1);
SET enable_wallaby_codec = 0;
ALTER TABLE t_array_reduce_in_ranges_default ADD COLUMN extra UInt8;
DETACH TABLE t_array_reduce_in_ranges_default;
ATTACH TABLE t_array_reduce_in_ranges_default;
SELECT length(ratios), arrayAll(r -> r > 0, ratios), extra FROM t_array_reduce_in_ranges_default;
DROP TABLE t_array_reduce_in_ranges_default;

-- The same expression as a fresh default is checked against the settings of the query that defines it.
DROP TABLE IF EXISTS t_array_reduce_in_ranges_fresh;
CREATE TABLE t_array_reduce_in_ranges_fresh (x Float64) ENGINE = MergeTree ORDER BY x;
ALTER TABLE t_array_reduce_in_ranges_fresh
    ADD COLUMN ratios Array(Float64) DEFAULT arrayReduceInRanges('estimateCompressionRatio(\'Wallaby\')', [(1, 2)], [x, x + 1]); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM system.columns WHERE database = currentDatabase() AND table = 't_array_reduce_in_ranges_fresh';
DROP TABLE t_array_reduce_in_ranges_fresh;
