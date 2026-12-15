-- The quantile of a column holding one value is that value, also past 2^24 total weight (was nan; DECIMAL_OVERFLOW for Date/DateTime).
SELECT quantileTDigestWeighted(0.9999999)(1, w), quantilesTDigestWeighted(0.9999999)(1, w) FROM values('w UInt64', 16777218, 2, 2);
SELECT quantileTDigestWeighted(0.9999999)(toDate('2020-01-01'), w), quantilesTDigestWeighted(0.9999999)(toDate('2020-01-01'), w) FROM values('w UInt64', 16777218, 2, 2);
SELECT quantileTDigestWeighted(0.9999999)(toDateTime('2020-01-01 00:00:00', 'UTC'), w), quantilesTDigestWeighted(0.9999999)(toDateTime('2020-01-01 00:00:00', 'UTC'), w) FROM values('w UInt64', 16777218, 2, 2);

-- Tail ranks past 2^24: one value of weight 2^24, then 1..200 of weight 1. The tail quantiles are not the maximum.
SELECT quantileTDigestWeighted(0.999998)(x, w), quantilesTDigestWeighted(0.999998, 0.999999)(x, w)
FROM (SELECT arrayJoin(arrayConcat([(0, 16777216)], arrayMap(i -> (i, 1), range(1, 201)))) AS t, t.1 AS x, t.2 AS w);
