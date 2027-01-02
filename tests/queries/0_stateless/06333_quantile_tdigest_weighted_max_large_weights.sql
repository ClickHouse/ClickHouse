-- https://github.com/ClickHouse/ClickHouse/issues/143397
-- Level 1 is the maximum also when merged centroid weights pass 2^24: 1000 rows of weight about 1e10, then 100 outliers of weight 1.
SELECT quantileTDigestWeighted(1)(x, w), quantilesTDigestWeighted(1)(x, w), max(x)
FROM (SELECT if(number < 1000, number, (number % 1000 + 1) * 1000000) AS x, if(number < 1000, 10000000000 + number * 7919, 1) AS w FROM numbers(1100));

-- The same data with small weights keeps every merged centroid below 2^24.
SELECT quantileTDigestWeighted(1)(x, w), quantilesTDigestWeighted(1)(x, w), max(x)
FROM (SELECT if(number < 1000, number, (number % 1000 + 1) * 1000000) AS x, if(number < 1000, 1000 + number * 7, 1) AS w FROM numbers(1100));
