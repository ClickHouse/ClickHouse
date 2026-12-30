select [()][0];

-- Values of `Tuple()` and `Nothing` take no memory, so an array of them keeps only a row count and the
-- cumulative UInt64 offsets of `Array(Tuple())` / `Array(Nothing)` could be grown past 2^64 for free (for
-- example by doubling with `arrayConcat`), after which a later filter writes out of bounds. Building such an
-- array must now be refused with TOO_LARGE_ARRAY_SIZE, while totals up to 2^64 - 1 still work.

-- The arrays are doubled in a recursive CTE, not in `arrayFold`: `arrayFold` permutes its result, and on this branch
-- `ColumnArray::permute` allocates an index of every element, which fails for 2^63 elements.

-- The statements below that build such arrays and succeed disable the Stress test's server-side AST fuzzer: it can turn
-- them into a walk over every element (e.g. DISTINCT hashes each one), which ignores KILL QUERY.

-- 1. Control: a single array of 2^63 empty tuples is still built.
WITH RECURSIVE r AS (SELECT materialize([tuple()]) AS x, 0 AS n UNION ALL SELECT arrayConcat(x, x), n + 1 FROM r WHERE n < 63)
SELECT length(x) FROM r WHERE n = 63 SETTINGS ast_fuzzer_runs = 0;
-- 2. The reported function: one more doubling overflows.
WITH RECURSIVE r AS (SELECT materialize([tuple()]) AS x, 0 AS n UNION ALL SELECT arrayConcat(x, x), n + 1 FROM r WHERE n < 64)
SELECT length(x) FROM r WHERE n = 64; -- { serverError TOO_LARGE_ARRAY_SIZE }

-- 3. Control: exactly 2^64 - 1 elements (three arguments, one constant) still work.
WITH RECURSIVE r AS (SELECT materialize([tuple()]) AS x, 0 AS n UNION ALL SELECT arrayConcat(x, x, [tuple()]), n + 1 FROM r WHERE n < 63)
SELECT length(x) FROM r WHERE n = 63 SETTINGS ast_fuzzer_runs = 0;
-- 4. One more element via arrayPushBack / arrayPushFront overflows.
WITH RECURSIVE r AS (SELECT materialize([tuple()]) AS x, 0 AS n UNION ALL SELECT arrayConcat(x, x, [tuple()]), n + 1 FROM r WHERE n < 63)
SELECT length(arrayPushBack(x, tuple())) FROM r WHERE n = 63; -- { serverError TOO_LARGE_ARRAY_SIZE }
WITH RECURSIVE r AS (SELECT materialize([tuple()]) AS x, 0 AS n UNION ALL SELECT arrayConcat(x, x, [tuple()]), n + 1 FROM r WHERE n < 63)
SELECT length(arrayPushFront(x, tuple())) FROM r WHERE n = 63; -- { serverError TOO_LARGE_ARRAY_SIZE }

-- 5. `if` over two arrays of the same type: the chosen row of each is 2^63, so the result overflows.
-- An empty array stays empty when doubled, so `x` has 2^63 elements only in row 0 and `y` only in row 1.
WITH RECURSIVE r AS (
    SELECT number, arrayResize(materialize([tuple()]), 1 - number) AS x, arrayResize(materialize([tuple()]), number) AS y, 0 AS n FROM numbers(2)
    UNION ALL SELECT number, arrayConcat(x, x), arrayConcat(y, y), n + 1 FROM r WHERE n < 63)
SELECT length(if(number = 0, x, y)) FROM r WHERE n = 63; -- { serverError TOO_LARGE_ARRAY_SIZE }
-- Control: a single source per row, no sum.
WITH RECURSIVE r AS (
    SELECT number, arrayResize(materialize([tuple()]), 1 - number) AS x, 0 AS n FROM numbers(2)
    UNION ALL SELECT number, arrayConcat(x, x), n + 1 FROM r WHERE n < 63)
SELECT length(if(number = 0, x, x)) FROM r WHERE n = 63 ORDER BY number SETTINGS ast_fuzzer_runs = 0;

-- 6. `if` over arrays of different types: the two 2^63 rows sum to 0.
WITH RECURSIVE r AS (
    SELECT number, arrayResize(materialize([tuple()]), 1 - number) AS x, arraySlice(emptyArrayToSingle(materialize([])), 1, number) AS y, 0 AS n FROM numbers(2)
    UNION ALL SELECT number, arrayConcat(x, x), arrayConcat(y, y), n + 1 FROM r WHERE n < 63)
SELECT length(if(number = 0, x, y)) FROM r WHERE n = 63; -- { serverError TOO_LARGE_ARRAY_SIZE }

-- 7. `Array(Nothing)` (`IColumnDummy`) overflows the same way; the control below stays under the limit.
-- `emptyArrayToSingle` builds the seed: `arrayResize` cannot make a default `Nothing` on every branch.
WITH RECURSIVE r AS (SELECT emptyArrayToSingle(materialize([])) AS x, 0 AS n UNION ALL SELECT arrayConcat(x, x), n + 1 FROM r WHERE n < 64)
SELECT length(x) FROM r WHERE n = 64; -- { serverError TOO_LARGE_ARRAY_SIZE }
WITH RECURSIVE r AS (SELECT emptyArrayToSingle(materialize([])) AS x, 0 AS n UNION ALL SELECT arrayConcat(x, x), n + 1 FROM r WHERE n < 63)
SELECT length(x) FROM r WHERE n = 63 SETTINGS ast_fuzzer_runs = 0;

-- 8. `array()` generic path (via arrayFlatten of a two-element array).
WITH RECURSIVE r AS (SELECT materialize([tuple()]) AS x, 0 AS n UNION ALL SELECT arrayConcat(x, x), n + 1 FROM r WHERE n < 63)
SELECT length(arrayFlatten([x, x])) FROM r WHERE n = 63; -- { serverError TOO_LARGE_ARRAY_SIZE }

-- 9. `arrayShingles`: three shingles of 2^63 - 1 overflow (on this branch the shingle size must fit `Int64`); the
-- control builds two shingles of 2^62, total 2^63.
WITH RECURSIVE r AS (SELECT materialize([tuple()]) AS x, 0 AS n UNION ALL SELECT arrayConcat(x, x), n + 1 FROM r WHERE n < 63)
SELECT length(arrayFlatten(arrayShingles(arrayConcat(x, [tuple()]), 9223372036854775807))) FROM r WHERE n = 63; -- { serverError TOO_LARGE_ARRAY_SIZE }
WITH RECURSIVE r AS (SELECT materialize([tuple()]) AS x, 0 AS n UNION ALL SELECT arrayConcat(x, x), n + 1 FROM r WHERE n < 62)
SELECT length(arrayFlatten(arrayShingles(arrayConcat(x, [tuple()]), 4611686018427387904))) FROM r WHERE n = 62 SETTINGS ast_fuzzer_runs = 0;

-- 10. `emptyArrayToSingle`: row 0 has 2^64 - 1 elements, the empty row 1 becomes one more.
WITH RECURSIVE r AS (
    SELECT number, arrayResize(materialize([tuple()]), 1 - number) AS x, 0 AS n FROM numbers(2)
    UNION ALL SELECT number, arrayConcat(x, x, arrayResize([tuple()], 1 - number)), n + 1 FROM r WHERE n < 63)
SELECT length(emptyArrayToSingle(x)) FROM r WHERE n = 63; -- { serverError TOO_LARGE_ARRAY_SIZE }

-- 11. Small control.
SELECT arrayConcat([tuple()], [tuple(), tuple()]);

-- 12. The reported table and filter: rows of 2^61 and 3 * 2^61 empty tuples, concatenated four times, wrap the offsets
-- to [2^63, 0]. The INSERT is refused, so the later filter cannot crash the server.
DROP TABLE IF EXISTS t_empty_tuples;
CREATE TABLE t_empty_tuples (x Array(Tuple()), number UInt8) ENGINE = Memory;
INSERT INTO t_empty_tuples
WITH RECURSIVE r AS (
    SELECT number, arrayResize(materialize([tuple()]), number * 2 + 1) AS x, 0 AS n FROM numbers(2)
    UNION ALL SELECT number, arrayConcat(x, x), n + 1 FROM r WHERE n < 61)
SELECT arrayConcat(x, x, x, x), number FROM r WHERE n = 61; -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT x FROM t_empty_tuples WHERE number = 0 OR length(x) % 2 = 1 LIMIT 1 FORMAT Null;
SELECT count() FROM t_empty_tuples;
SELECT 1;
DROP TABLE t_empty_tuples;
