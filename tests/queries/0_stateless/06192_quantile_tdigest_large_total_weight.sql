-- The quantile of a column holding one value is that value, also past 2^24 total weight (was nan; DECIMAL_OVERFLOW for Date/DateTime).
SELECT quantileTDigestWeighted(0.9999999)(1, w), quantilesTDigestWeighted(0.9999999)(1, w) FROM values('w UInt64', 16777218, 2, 2);
SELECT quantileTDigestWeighted(0.9999999)(toDate('2020-01-01'), w), quantilesTDigestWeighted(0.9999999)(toDate('2020-01-01'), w) FROM values('w UInt64', 16777218, 2, 2);
SELECT quantileTDigestWeighted(0.9999999)(toDateTime('2020-01-01 00:00:00', 'UTC'), w), quantilesTDigestWeighted(0.9999999)(toDateTime('2020-01-01 00:00:00', 'UTC'), w) FROM values('w UInt64', 16777218, 2, 2);

-- Tail ranks past 2^24: one value of weight 2^24, then 1..200 of weight 1. The tail quantiles are not the maximum.
SELECT quantileTDigestWeighted(0.999998)(x, w), quantilesTDigestWeighted(0.999998, 0.999999)(x, w)
FROM (SELECT arrayJoin(arrayConcat([(0, 16777216)], arrayMap(i -> (i, 1), range(1, 201)))) AS t, t.1 AS x, t.2 AS w);

-- Interpolation between two distinct values past 2^24 total weight (was nan): the rank is halfway between 100 and 200.
SELECT quantileTDigestWeighted(16777219.5 / 16777221)(x, w), quantilesTDigestWeighted(16777219.5 / 16777221)(x, w)
FROM values('x UInt64, w UInt64', (0, 16777218), (100, 2), (200, 1));

-- Level 1 past 2^53 total weight: the rank of the centroid at 2 rounds up to the total, the result is still the maximum.
SELECT quantileTDigestWeighted(1)(x, w), quantilesTDigestWeighted(1, 0, 1)(x, w), max(x)
FROM values('x UInt64, w UInt64', (0, 9007199254740992), (1, 4), (2, 1), (100, 1));
