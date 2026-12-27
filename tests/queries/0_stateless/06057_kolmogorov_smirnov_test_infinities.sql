-- https://github.com/ClickHouse/ClickHouse/issues/138048

-- Identical empirical distributions, so every statistic is 0 with p-value 1: finite support, the same with
-- infinities, permuted rows, and the repeated infinities in the first sample. NaN rows are ignored.
SELECT
    kolmogorovSmirnovTest('two-sided', 'exact')(v, g),
    kolmogorovSmirnovTest('two-sided', 'asymptotic')(v, g),
    kolmogorovSmirnovTest('less', 'asymptotic')(v, g),
    kolmogorovSmirnovTest('greater', 'asymptotic')(v, g)
FROM values('v Float64, g UInt8',
    (-10, 0), (0, 0), (10, 0), (nan, 0),
    (-10, 1), (-10, 1), (0, 1), (0, 1), (10, 1), (10, 1), (nan, 1));

SELECT
    kolmogorovSmirnovTest('two-sided', 'exact')(v, g),
    kolmogorovSmirnovTest('two-sided', 'asymptotic')(v, g),
    kolmogorovSmirnovTest('less', 'asymptotic')(v, g),
    kolmogorovSmirnovTest('greater', 'asymptotic')(v, g)
FROM values('v Float64, g UInt8',
    (-inf, 0), (0, 0), (inf, 0), (nan, 0),
    (-inf, 1), (-inf, 1), (0, 1), (0, 1), (inf, 1), (inf, 1), (nan, 1));

SELECT
    kolmogorovSmirnovTest('two-sided', 'exact')(v, g),
    kolmogorovSmirnovTest('two-sided', 'asymptotic')(v, g),
    kolmogorovSmirnovTest('less', 'asymptotic')(v, g),
    kolmogorovSmirnovTest('greater', 'asymptotic')(v, g)
FROM values('v Float64, g UInt8',
    (nan, 1), (inf, 1), (-inf, 0), (0, 1), (inf, 0), (-inf, 1),
    (nan, 0), (0, 0), (inf, 1), (-inf, 1), (0, 1));

SELECT
    kolmogorovSmirnovTest('two-sided', 'exact')(v, g),
    kolmogorovSmirnovTest('two-sided', 'asymptotic')(v, g),
    kolmogorovSmirnovTest('less', 'asymptotic')(v, g),
    kolmogorovSmirnovTest('greater', 'asymptotic')(v, g)
FROM values('v Float64, g UInt8',
    (-inf, 1), (0, 1), (inf, 1), (nan, 1),
    (-inf, 0), (-inf, 0), (0, 0), (0, 0), (inf, 0), (inf, 0), (nan, 0));

-- The second sample repeats the first 11 times, so 1/3 and 11/33 must cancel exactly.
SELECT
    kolmogorovSmirnovTest('two-sided', 'exact')(v, g),
    kolmogorovSmirnovTest('two-sided', 'asymptotic')(v, g),
    kolmogorovSmirnovTest('less', 'asymptotic')(v, g),
    kolmogorovSmirnovTest('greater', 'asymptotic')(v, g)
FROM (SELECT arrayJoin([-inf, 0., inf]) AS v, number > 0 AS g FROM numbers(12));

SELECT
    kolmogorovSmirnovTest('two-sided', 'exact')(v, g),
    kolmogorovSmirnovTest('two-sided', 'asymptotic')(v, g),
    kolmogorovSmirnovTest('less', 'asymptotic')(v, g),
    kolmogorovSmirnovTest('greater', 'asymptotic')(v, g)
FROM (SELECT arrayJoin([-10., 0., 10.]) AS v, number > 0 AS g FROM numbers(12));

-- Different distributions with a repeated -inf: x = {-inf, 5}, y = {-inf, -inf, -inf, -inf, 5, 6}.
-- F1 - F2 is -1/6 at -inf and 1/6 at 5, so the statistic is 1/6 for every alternative.
SELECT
    roundBankers(kolmogorovSmirnovTest('two-sided', 'exact')(v, g).1, 6),
    roundBankers(kolmogorovSmirnovTest('less', 'exact')(v, g).1, 6),
    roundBankers(kolmogorovSmirnovTest('greater', 'exact')(v, g).1, 6)
FROM values('v Float64, g UInt8',
    (-inf, 0), (5, 0), (-inf, 1), (-inf, 1), (-inf, 1), (-inf, 1), (5, 1), (6, 1));
