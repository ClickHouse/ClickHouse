SELECT arrayCumulativeSum([1, 1, 1, 1]);
SELECT arrayCumulativeSum([1, 2, 3, -4, 5]);
SELECT arrayCumulativeSum(CAST([] AS Array(Int32)));
SELECT arrayCumulativeSum([1.5, 2.5, -1.0]);
SELECT arrayCumulativeSum(x -> x * 2, [1, 2, 3]);
SELECT arrayCumulativeSum((x, y) -> x + y, [1, 2, 3], [10, 20, 30]);
SELECT arrayCumulativeSum(materialize([1, 2, 3])) = arrayCumSum(materialize([1, 2, 3]));
SELECT name, alias_to, case_insensitive FROM system.functions WHERE name = 'arrayCumulativeSum';
SELECT arraycumulativesum([1, 2, 3]); -- { serverError UNKNOWN_FUNCTION }
