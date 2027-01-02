-- A row of an `AggregateFunction` column that takes the default in `NativeWithDefaults` gets the empty state of the function.

-- `sum` with the defaults mask `[1, 0]` and the state of 7.
SELECT finalizeAggregation(x) FROM format(NativeWithDefaults, 'x AggregateFunction(sum, UInt64)', x'010201781e41676772656761746546756e6374696f6e2873756d2c2055496e743634290101000700000000000000');

-- `groupArray` with the defaults mask `[1, 0, 1]` and the state of `[5, 6]`.
SELECT finalizeAggregation(x) FROM format(NativeWithDefaults, 'x AggregateFunction(groupArray, UInt64)', x'010301782541676772656761746546756e6374696f6e2867726f757041727261792c2055496e74363429010100010205000000000000000600000000000000');
SELECT groupArrayMerge(x) FROM format(NativeWithDefaults, 'x AggregateFunction(groupArray, UInt64)', x'010301782541676772656761746546756e6374696f6e2867726f757041727261792c2055496e74363429010100010205000000000000000600000000000000');
