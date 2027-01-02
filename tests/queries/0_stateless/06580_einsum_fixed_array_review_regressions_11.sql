-- Regressions for `FixedArray` and the lambda form of `einsum`.

SET allow_experimental_fixed_array_type = 1;

SELECT 'A lambda function with a tensor element passed by its alias to a function that binds a name of the element';
WITH (fn, a) -> fn(0) AS invoke
SELECT einsum(i -> length(arrayMap((x -> a[i]) AS f, [0])) + invoke(f, [100, 200])) FROM (SELECT [1, 2] AS a); -- { serverError BAD_ARGUMENTS }
-- The same when the alias is used before it is defined.
WITH (fn, a) -> fn(0) AS invoke
SELECT einsum(i -> invoke(f, [100, 200]) + length(arrayMap((x -> a[i]) AS f, [0]))) FROM (SELECT [1, 2] AS a); -- { serverError BAD_ARGUMENTS }
-- Through another alias.
WITH (fn, a) -> fn(0) AS invoke
SELECT einsum(i -> length(arrayMap((x -> a[i]) AS f, [0])) + length([f] AS g) + invoke(g[1], [100, 200])) FROM (SELECT [1, 2] AS a); -- { serverError BAD_ARGUMENTS }
-- Without shadowing, the result is the same as with `arrayMap`.
WITH (fn, c) -> fn(0) AS invoke
SELECT einsum(i -> length(arrayMap((x -> a[i]) AS f, [0])) + invoke(f, [100, 200])) FROM (SELECT [1, 2] AS a);
WITH (fn, c) -> fn(0) AS invoke
SELECT arrayMap(i -> length(arrayMap((x -> a[i]) AS f, [0])) + invoke(f, [100, 200]), [1, 2]) FROM (SELECT [1, 2] AS a);

SELECT '`formatRow` serializes `FixedArray` without the sizes';
SELECT * FROM format(RowBinary, 'x FixedArray(1, UInt8)', formatRow('RowBinary', [5]::FixedArray(1, UInt8)));
SELECT * FROM format(RowBinary, 'x Tuple(FixedArray(2, UInt8), String)', formatRowNoNewline('RowBinary', ([5, 6]::FixedArray(2, UInt8), 'a')));
SELECT formatRowNoNewline('TSVWithNamesAndTypes', [1, 2]::FixedArray(2, UInt8) AS x);

SELECT 'The key condition does not match an expression that depends on the names of the arguments';
DROP TABLE IF EXISTS fixed_array_names;
CREATE TABLE fixed_array_names (x FixedArray(1, UInt64)) ENGINE = MergeTree
ORDER BY cityHash64(formatRowNoNewline('TabSeparatedWithNames', x, 1)) SETTINGS index_granularity = 1;
INSERT INTO fixed_array_names SELECT [number] FROM numbers(3);
SELECT count() FROM fixed_array_names
WHERE formatRowNoNewline('TabSeparatedWithNames', x, toUInt8(1)) =
    (SELECT formatRowNoNewline('TabSeparatedWithNames', x, toUInt8(1)) FROM fixed_array_names WHERE x = [1] SETTINGS use_primary_key = 0)
SETTINGS use_query_condition_cache = 0;
DROP TABLE fixed_array_names;

SELECT 'An element that does not fit in `Values` is an error with `input_format_null_as_default`';
SELECT * FROM format(Values, 'x FixedArray(2, UInt8)', '(array(toInt16(-1), toInt16(2)))')
SETTINGS input_format_null_as_default = 1, input_format_values_deduce_templates_of_expressions = 0; -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT * FROM format(Values, 'x FixedArray(2, UInt8)', '(array(toInt16(1), toInt16(2)))')
SETTINGS input_format_null_as_default = 1, input_format_values_deduce_templates_of_expressions = 0;

SELECT 'Quoted `FixedArray` in `Values` without interpreting expressions';
SELECT * FROM format(Values, 'x FixedArray(2, UInt8)', '(''[1,2]'')')
SETTINGS input_format_values_interpret_expressions = 0, input_format_values_deduce_templates_of_expressions = 0;

SELECT '`ARRAY JOIN` of a `FixedArray` column with a Nested-like sibling column';
DROP TABLE IF EXISTS fixed_array_nested_prefix;
CREATE TABLE fixed_array_nested_prefix (x FixedArray(2, UInt8), `x.a` Array(UInt8)) ENGINE = Memory;
INSERT INTO fixed_array_nested_prefix VALUES ([1, 2], [9]);
SELECT x FROM fixed_array_nested_prefix ARRAY JOIN x;
DROP TABLE fixed_array_nested_prefix;
