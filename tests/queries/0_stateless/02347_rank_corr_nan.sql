SELECT rankCorr(number, nan) FROM numbers(10);

-- A NaN in either argument skips the whole row, so the result does not depend on the row order.
SELECT roundBankers(rankCorr(x, y), 6) FROM (SELECT arrayJoin(arrayZip([1., 5., 3., nan, 2., 8., 4., 7.], arrayMap(i -> toFloat64(i), range(8)))) AS t, t.1 AS x, t.2 AS y);
SELECT roundBankers(rankCorr(x, y), 6) FROM (SELECT arrayJoin(arrayReverse(arrayZip([1., 5., 3., nan, 2., 8., 4., 7.], arrayMap(i -> toFloat64(i), range(8))))) AS t, t.1 AS x, t.2 AS y);
SELECT roundBankers(rankCorr(y, x), 6) FROM (SELECT arrayJoin(arrayZip([1., 5., 3., nan, 2., 8., 4., 7.], arrayMap(i -> toFloat64(i), range(8)))) AS t, t.1 AS x, t.2 AS y);
SELECT roundBankers(rankCorr(y, x), 6) FROM (SELECT arrayJoin(arrayReverse(arrayZip([1., 5., 3., nan, 2., 8., 4., 7.], arrayMap(i -> toFloat64(i), range(8))))) AS t, t.1 AS x, t.2 AS y);
