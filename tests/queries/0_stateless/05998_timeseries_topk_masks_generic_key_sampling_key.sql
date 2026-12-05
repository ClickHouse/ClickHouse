-- `timeSeriesTopKMasks` and `timeSeriesBottomKMasks` take a key of any comparable type and an optional sampling key,
-- which breaks a tie between equal values before the key does.

SET enable_time_series_aggregate_functions = 1;

SELECT '--- the sampling key decides a tie between String keys, whichever order the rows arrive in ---';
-- Series `a` has the smaller key but the larger sampling key, so series `b` wins.
WITH [('a', 500::UInt64, [1.]), ('b', 100::UInt64, [1.])]::Array(Tuple(String, UInt64, Array(Float64))) AS series
SELECT timeSeriesBottomKMasks(1, s.1, s.2, s.3) FROM (SELECT arrayJoin(series) AS s);
WITH [('b', 100::UInt64, [1.]), ('a', 500::UInt64, [1.])]::Array(Tuple(String, UInt64, Array(Float64))) AS series
SELECT timeSeriesBottomKMasks(1, s.1, s.2, s.3) FROM (SELECT arrayJoin(series) AS s);
WITH [('a', 500::UInt64, [1.]), ('b', 100::UInt64, [1.])]::Array(Tuple(String, UInt64, Array(Float64))) AS series
SELECT timeSeriesTopKMasks(1, s.1, s.2, s.3) FROM (SELECT arrayJoin(series) AS s);

SELECT '--- without the sampling key the smaller key wins ---';
WITH [('b', [1.]), ('a', [1.])]::Array(Tuple(String, Array(Float64))) AS series
SELECT timeSeriesTopKMasks(1, s.1, s.2) FROM (SELECT arrayJoin(series) AS s);

SELECT '--- the key and the sampling key survive a State/Merge round-trip ---';
-- One partial state per series, cast through its serialized bytes, so only the merge can resolve the tie.
WITH [('a', 500::UInt64, [1.]), ('b', 100::UInt64, [1.])]::Array(Tuple(String, UInt64, Array(Float64))) AS series
SELECT timeSeriesTopKMasksMerge(CAST(state, 'AggregateFunction(timeSeriesTopKMasks, UInt64, String, UInt64, Array(Float64))'))
FROM (SELECT s.1 AS series_key, CAST(timeSeriesTopKMasksState(1::UInt64, s.1, s.2, s.3) AS String) AS state
      FROM (SELECT arrayJoin(series) AS s) GROUP BY series_key);
