-- Tags: no-fasttest
-- no-fasttest: requires datasketches library

-- The sketch library silently ignores infinite values, so `serializedTDigest` must reject them
-- instead of returning a sketch that does not represent all the input rows.

SELECT serializedTDigest(x) FROM (SELECT arrayJoin([1., inf, 2.5]) AS x) FORMAT Null; -- { serverError BAD_ARGUMENTS }
SELECT serializedTDigest(x) FROM (SELECT arrayJoin([1., -inf, 2.5]) AS x) FORMAT Null; -- { serverError BAD_ARGUMENTS }
SELECT serializedTDigest(toFloat32(x)) FROM (SELECT arrayJoin([1., inf]) AS x) FORMAT Null; -- { serverError BAD_ARGUMENTS }

-- `NaN` values are skipped, like in the other quantile functions.
WITH serializedTDigest(x) AS s
SELECT
    arraySum(JSONExtract(centroidsFromTDigest(s), 'weights', 'Array(Int64)')),
    percentileFromTDigest(s, 0.5)
FROM (SELECT arrayJoin([1., nan, 2.5, 4.]) AS x);

-- Finite values keep working.
WITH serializedTDigest(x) AS s
SELECT arraySum(JSONExtract(centroidsFromTDigest(s), 'weights', 'Array(Int64)'))
FROM (SELECT arrayJoin([1., 2.5, -1e308, 1e308]) AS x);
