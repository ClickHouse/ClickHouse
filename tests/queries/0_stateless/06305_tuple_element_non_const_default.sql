-- `tupleElement` with only constant arguments is folded by
-- `IExecutableFunction::defaultImplementationForConstantArguments`, which unwraps the `ColumnConst`
-- arguments before `executeImpl` runs. Only the second argument is required to be constant
-- (`getArgumentsThatAreAlwaysConstant()`), so a non-constant *third* argument -- the optional default
-- value -- switches that unwrapping off and makes `executeImpl` (src/Functions/tupleElement.cpp)
-- handle a constant first argument itself: it unwraps the `ColumnConst`, extracts the element from
-- the single constant row, and re-wraps the result into a `ColumnConst` of the block's size.
--
-- Expected behaviour per the `FunctionDocumentation` block of `REGISTER_FUNCTION(TupleElement)` in
-- src/Functions/tupleElement.cpp: "An optional third argument specifies a default value which is
-- returned instead of throwing an exception when the accessed element does not exist." The same block
-- also says "All arguments must be constants", which describes the folded form; the implementation
-- requires it of the element selector alone. So every case below evaluates the documented, fully
-- constant form in the same row as the non-constant one: making the default value non-constant must
-- not change which value comes back.
--
-- Every case prints one row per input row, so a wrongly sized re-wrap would change the number of
-- rows, and the per-row default makes it visible whether the default or the element was returned.
--
-- `optimize_functions_to_subcolumns` is pinned because the test randomizer sets it: it rewrites
-- `tupleElement` over a table column into a subcolumn read, which skips the function.

SET optimize_functions_to_subcolumns = 0;

-- The element exists, so every row gets the element of the constant tuple and no default at all.
SELECT 'tuple, element found', number, tupleElement(tuple(1, 'a'), 1, number), tupleElement(tuple(1, 'a'), 1, 'd')
FROM numbers(3) ORDER BY number;

-- A constant array of tuples: the extracted element is wrapped back into the array for every row.
SELECT 'array of tuples, element found', number,
       tupleElement([(1, 'a'), (2, 'b')], 1, number), tupleElement([(1, 'a'), (2, 'b')], 1, 'd')
FROM numbers(2) ORDER BY number;

-- A constant `Nullable(Tuple(...))`: the constant column holds a nullable column, and the extracted
-- element is promoted to `Nullable(String)` so that it can represent an outer NULL -- the same type
-- the subcolumn path `t.b` returns for this input.
SELECT 'nullable tuple, element found', number,
       tupleElement(CAST((1, 'x') AS Nullable(Tuple(a UInt8, b String))), 'b', number) AS v, toTypeName(v),
       tupleElement(CAST((1, 'x') AS Nullable(Tuple(a UInt8, b String))), 'b', 'd')
FROM numbers(2) ORDER BY number;

-- `QBit(BFloat16, 2)` has 16 elements, so element 999 does not exist: the default is returned, and it
-- is the default of that very row, not of the first one.
SELECT 'qbit, element missing', number,
       tupleElement(CAST([0.5, 1.5] AS QBit(BFloat16, 2)), 999, number),
       tupleElement(CAST([0.5, 1.5] AS QBit(BFloat16, 2)), 999, 'none')
FROM numbers(3) ORDER BY number;

-- Without a default value a missing element stays an error.
SELECT tupleElement((1, 2), 5); -- { serverError ARGUMENT_OUT_OF_BOUND }

-- A `JSON` first argument reaches the same unwrapping in `executeImpl`, where the element name must be
-- a constant String. That requirement is already enforced while the result type is built, so a
-- non-constant name never gets as far as the check inside `executeImpl`.
SELECT 'json, path found', tupleElement(materialize('{"a":42}'::JSON), 'a');
SELECT tupleElement(materialize('{"a":42}'::JSON), materialize('a')); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
