-- One state merged 2000 times: the merged state must not grow with the number of merges.
SELECT length(hex(quantileGKMergeState(100, 0.5)(s))) / 2 < 100000, abs(quantileGKMerge(100, 0.5)(s) - 1000) <= 20
FROM (SELECT quantileGKState(100, 0.5)(number) OVER () AS s FROM numbers(2000));

-- 200 different interleaved states.
SELECT length(hex(quantilesGKMergeState(100, 0.1, 0.5, 0.9)(s))) / 2 < 500000,
       arrayMap((q, p) -> abs(q - p) <= 10001, quantilesGKMerge(100, 0.1, 0.5, 0.9)(s), [100000, 500000, 900000])
FROM (SELECT quantilesGKState(100, 0.1, 0.5, 0.9)(number) AS s FROM numbers(1000000) GROUP BY number % 200);

-- Equal values are not joined while the summary is exact.
SELECT quantilesGKMerge(10000, 0.05, 0.15, 0.25, 0.55, 0.95)(s)
FROM (SELECT quantilesGKState(10000, 0.05, 0.15, 0.25, 0.55, 0.95)(number % 10) AS s FROM numbers(10000) GROUP BY intDiv(number, 10));
