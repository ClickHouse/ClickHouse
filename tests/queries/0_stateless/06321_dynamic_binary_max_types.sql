-- An empty `Array(Dynamic)` encodes `max_types` in the third byte.
SELECT dynamicType(d) FROM format(RowBinary, 'd Dynamic', unhex('1e2b0000'));
SELECT dynamicType(d) FROM format(RowBinary, 'd Dynamic', unhex('1e2bfe00'));
SELECT dynamicType(d) FROM format(RowBinary, 'd Dynamic', unhex('1e2bff00')); -- { serverError INCORRECT_DATA }
