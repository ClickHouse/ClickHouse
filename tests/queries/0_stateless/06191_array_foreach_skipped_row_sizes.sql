-- The issue's reproducer: the row skipped by -If has arrays of different sizes.
SELECT argMaxArrayIf(a, b, cond), argMaxForEachIf(a, b, cond)
FROM VALUES('a Array(Int32), b Array(Int32), cond UInt8', ([1, 2], [10], 0), ([3], [20], 1));

-- Each argument must be read at its own position: a fix that only compares sizes pairs a[i] with the wrong b.
SELECT argMaxArrayIf(a, b, cond), argMaxForEachIf(a, b, cond), argMaxArrayIf(a, b, toNullable(cond)), argMaxForEachIf(a, b, toNullable(cond))
FROM VALUES('a Array(Int32), b Array(Int32), cond UInt8', ([1, 2], [10], 0), ([3, 4], [40, 30], 1), ([5], [35], 1));

-- GROUP BY (addBatch).
SELECT k, argMaxArrayIf(a, b, cond), argMaxForEachIf(a, b, cond)
FROM VALUES('k UInt8, a Array(Int32), b Array(Int32), cond UInt8', (1, [1, 2], [10], 0), (1, [3, 4], [40, 30], 1), (2, [5], [35], 1))
GROUP BY k ORDER BY k;

-- Other wrappers that skip rows.
SELECT argMaxArrayResample(0, 2, 1)(a, b, k), argMaxForEachResample(0, 2, 1)(a, b, k)
FROM VALUES('a Array(Int32), b Array(Int32), k UInt8', ([1, 2], [10], 5), ([3], [20], 1));
SELECT n, argMaxArray(a, b) OVER w, argMaxForEach(a, b) OVER w
FROM VALUES('n UInt8, a Array(Int32), b Array(Int32)', (0, [1, 2], [10]), (1, [3], [20]))
WINDOW w AS (ORDER BY n ROWS BETWEEN 1 FOLLOWING AND 1 FOLLOWING) ORDER BY n;

-- A row that is aggregated must still have arrays of equal sizes.
SELECT argMaxArrayIf(a, b, cond) FROM VALUES('a Array(Int32), b Array(Int32), cond UInt8', ([1, 2], [10], 0), ([3, 4], [20], 1)); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT argMaxForEachIf(a, b, cond) FROM VALUES('a Array(Int32), b Array(Int32), cond UInt8', ([1, 2], [10], 0), ([3, 4], [20], 1)); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }

-- Many misaligned rows, a String argument (copied by `cut`), and the same aggregates over the rows WHERE keeps: both lines are equal.
DROP TABLE IF EXISTS t_skipped_rows;
CREATE TABLE t_skipped_rows (a Array(UInt32), b Array(UInt64), s Array(String)) ENGINE = Memory;
INSERT INTO t_skipped_rows SELECT arrayMap(x -> (number * 7 + x) % 101, range(number % 4)), arrayMap(x -> number * 10 + x, range(number % 3 + number % 2)),
    arrayMap(x -> toString((number * 13 + x) % 97), range(number % 4)) FROM numbers(1000);
SELECT argMaxArrayIf(s, b, length(s) = length(b)), argMaxForEachIf(a, b, length(a) = length(b)), uniqExactArrayIf(a, b, length(a) = length(b)), uniqExactForEachIf(a, b, length(a) = length(b)) FROM t_skipped_rows;
SELECT argMaxArray(s, b), argMaxForEach(a, b), uniqExactArray(a, b), uniqExactForEach(a, b) FROM t_skipped_rows WHERE length(a) = length(b);
DROP TABLE t_skipped_rows;
