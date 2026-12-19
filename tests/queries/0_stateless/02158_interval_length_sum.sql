SELECT intervalLengthSum(x, y) FROM values('x Int64, y Int64', (0, 10), (5, 5), (5, 6), (1, -1));

-- A NaN start or end makes the result NaN, whatever the order of the intervals.
SELECT intervalLengthSum(a, b) FROM (SELECT arrayJoin([(1., 3.), (nan, 2.), (2., 5.), (4., nan)]) AS t, t.1 AS a, t.2 AS b) SETTINGS max_threads = 1;
SELECT intervalLengthSum(a, b) FROM (SELECT arrayJoin([(4., nan), (2., 5.), (nan, 2.), (1., 3.)]) AS t, t.1 AS a, t.2 AS b) SETTINGS max_threads = 1;
SELECT intervalLengthSum(toFloat32(a), toFloat32(b)) FROM (SELECT arrayJoin([(4., nan), (2., 5.), (nan, 2.), (1., 3.)]) AS t, t.1 AS a, t.2 AS b) SETTINGS max_threads = 1;
SELECT intervalLengthSum(a, b) FROM values('a Nullable(Float64), b Nullable(Float64)', (1, 3), (2, 5), (NULL, 2), (4, nan));
SELECT intervalLengthSumMerge(s) FROM (SELECT intervalLengthSumState(a, b) AS s FROM values('a Float64, b Float64', (1, 3), (2, 5)) UNION ALL SELECT intervalLengthSumState(a, b) FROM values('a Float64, b Float64', (4, nan)));
SELECT intervalLengthSumMerge(s) FROM (SELECT arrayJoin([intervalLengthSumState(a, b), intervalLengthSumState(a + 10, b + 10)]) AS s FROM values('a Float64, b Float64', (1, 3), (2, 5), (4, nan)));
SELECT intervalLengthSum(a, b) FROM (SELECT arrayJoin([(1., 3.), (2., 5.), (-inf, 0.), (7., inf)]) AS t, t.1 AS a, t.2 AS b);

-- A merged state that holds a NaN segment stays unsorted: the first byte of the state is its sorted flag (00 vs 01 without NaN).
SELECT substring(hex(intervalLengthSumMergeState(s)), 1, 2) FROM (SELECT arrayJoin([intervalLengthSumState(a, b), intervalLengthSumState(a + 10, b + 10)]) AS s FROM values('a Float64, b Float64', (1, 3), (2, 5), (4, nan)));
SELECT substring(hex(intervalLengthSumMergeState(s)), 1, 2) FROM (SELECT arrayJoin([intervalLengthSumState(a, b), intervalLengthSumState(a + 10, b + 10)]) AS s FROM values('a Float64, b Float64', (1, 3), (2, 5), (4, 6)));
