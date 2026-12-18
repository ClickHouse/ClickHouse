select [()][0];

-- Values of `Tuple()` and `Nothing` take no memory, so an array of them keeps only a row count and the
-- cumulative UInt64 offsets of `Array(Tuple())` / `Array(Nothing)` could be grown past 2^64 for free (for
-- example by doubling with `arrayConcat`), after which a later filter writes out of bounds. Building such an
-- array must now be refused with TOO_LARGE_ARRAY_SIZE, while totals up to 2^64 - 1 still work.

-- 1. Control: a single array of 2^63 empty tuples is still built.
SELECT length(arrayFold((acc, i) -> arrayConcat(acc, acc), range(63), materialize([tuple()])));
-- 2. The reported function: one more doubling overflows.
SELECT length(arrayFold((acc, i) -> arrayConcat(acc, acc), range(64), materialize([tuple()]))); -- { serverError TOO_LARGE_ARRAY_SIZE }

-- 3. Control: exactly 2^64 - 1 elements (three arguments, one constant) still work.
SELECT length(arrayFold((acc, i) -> arrayConcat(acc, acc, [tuple()]), range(63), materialize([tuple()])));
-- 4. One more element via arrayPushBack / arrayPushFront overflows.
SELECT length(arrayPushBack(arrayFold((acc, i) -> arrayConcat(acc, acc, [tuple()]), range(63), materialize([tuple()])), tuple())); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT length(arrayPushFront(arrayFold((acc, i) -> arrayConcat(acc, acc, [tuple()]), range(63), materialize([tuple()])), tuple())); -- { serverError TOO_LARGE_ARRAY_SIZE }

-- 5. `if` over two arrays of the same type: the chosen row of each is 2^63, so the result overflows.
SELECT length(if(number = 0, x, y)) FROM (SELECT number,
    arrayFold((acc, i) -> arrayConcat(acc, acc), range((number = 0) ? 63 : 0), materialize([tuple()])) AS x,
    arrayFold((acc, i) -> arrayConcat(acc, acc), range((number = 0) ? 0 : 63), materialize([tuple()])) AS y
    FROM numbers(2)); -- { serverError TOO_LARGE_ARRAY_SIZE }
-- Control: a single source per row, no sum.
SELECT length(if(number = 0, x, x)) FROM (SELECT number,
    arrayFold((acc, i) -> arrayConcat(acc, acc), range((number = 0) ? 63 : 0), materialize([tuple()])) AS x
    FROM numbers(2) ORDER BY number);

-- 6. `if` over arrays of different types (`ColumnArray::insertFromEither`): the two 2^63 rows sum to 0.
SELECT length(if(number = 0, x, y)) FROM (SELECT number,
    arrayFold((acc, i) -> arrayConcat(acc, acc), range((number = 0) ? 63 : 0), materialize([tuple()])) AS x,
    arrayFold((acc, i) -> arrayConcat(acc, acc), range((number = 0) ? 0 : 63), arrayResize(materialize([]), 1)) AS y
    FROM numbers(2)); -- { serverError TOO_LARGE_ARRAY_SIZE }

-- 7. `Array(Nothing)` (`IColumnDummy`) overflows the same way; the control below stays under the limit.
SELECT length(arrayFold((acc, i) -> arrayConcat(acc, acc), range(64), arrayResize(materialize([]), 1))); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT length(arrayFold((acc, i) -> arrayConcat(acc, acc), range(63), arrayResize(materialize([]), 1)));

-- 8. `array()` generic path (via arrayFlatten of a two-element array).
SELECT length(arrayFlatten([
    arrayFold((acc, i) -> arrayConcat(acc, acc), range(63), materialize([tuple()])),
    arrayFold((acc, i) -> arrayConcat(acc, acc), range(63), materialize([tuple()]))])); -- { serverError TOO_LARGE_ARRAY_SIZE }

-- 9. `arrayShingles`; the control builds two shingles of 2^62, total 2^63.
SELECT length(arrayFlatten(arrayShingles(arrayConcat(arrayFold((acc, i) -> arrayConcat(acc, acc), range(63), materialize([tuple()])), [tuple()]), 9223372036854775808))); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT length(arrayFlatten(arrayShingles(arrayConcat(arrayFold((acc, i) -> arrayConcat(acc, acc), range(62), materialize([tuple()])), [tuple()]), 4611686018427387904)));

-- 10. `emptyArrayToSingle`.
SELECT length(emptyArrayToSingle(x)) FROM (SELECT
    arrayFold((acc, i) -> arrayConcat(acc, acc, [tuple()]), range((number = 0) ? 63 : 0), arrayResize(materialize([tuple()]), 1 - number)) AS x
    FROM numbers(2)); -- { serverError TOO_LARGE_ARRAY_SIZE }

-- 11. Small control.
SELECT arrayConcat([tuple()], [tuple(), tuple()]);

-- 12. The reported shape (63 nested arrayConcat doublings of two rows): the INSERT is refused, so the later filter cannot crash the server.
DROP TABLE IF EXISTS t_empty_tuples;
CREATE TABLE t_empty_tuples (x Array(Tuple()), number UInt8) ENGINE = Memory;
INSERT INTO t_empty_tuples SELECT x, number FROM (
    SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (
    SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (
    SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (
    SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (
    SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (
    SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (
    SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (
    SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (
    SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (SELECT arrayConcat(x, x) AS x, number FROM (
    SELECT arrayResize(materialize([tuple()]), number * 2 + 1) AS x, number FROM numbers(2))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT x FROM t_empty_tuples WHERE number = 0 OR length(x) % 2 = 1 LIMIT 1 FORMAT Null;
SELECT count() FROM t_empty_tuples;
SELECT 1;
DROP TABLE t_empty_tuples;
