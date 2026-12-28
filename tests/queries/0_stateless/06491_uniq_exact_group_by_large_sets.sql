-- `uniqExact` with GROUP BY where the sets of the groups are large (two-level): the inserts prefetch the cells of the rows ahead.
-- The values are not repeated in adjacent rows, and one group is small, so a batch has rows of sets of both kinds.
-- With one thread the sets never become two-level, so the number of threads is pinned.

SELECT k, uniqExact(v) FROM (SELECT number % 1000 = 0 AS k, intHash64(number % 700000) AS v FROM numbers(3000000)) GROUP BY k ORDER BY k SETTINGS max_threads = 4;
SELECT k, uniqExact(v) FROM (SELECT number % 3 AS k, reinterpretAsUUID(sipHash128(number % 900000)) AS v FROM numbers(3000000)) GROUP BY k ORDER BY k SETTINGS max_threads = 4;
SELECT k, uniqExact(v) FROM (SELECT number % 3 AS k, toInt128(number % 900000) * 1000000007 AS v FROM numbers(3000000)) GROUP BY k ORDER BY k SETTINGS max_threads = 1;
SELECT k, uniqExact(v), uniqExactIf(v, number % 2 = 0) FROM (SELECT number, number % 2 AS k, intHash64(number % 700000) AS v FROM numbers(3000000)) GROUP BY k ORDER BY k SETTINGS max_threads = 4;
