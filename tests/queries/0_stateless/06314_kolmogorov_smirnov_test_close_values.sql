-- https://github.com/ClickHouse/ClickHouse/issues/138643

-- Values that differ by less than 1e-7 are not ties, so the result does not depend on the scale of the values.
SELECT
    arrayJoin([1e-12, 1e-9, 1., 1e9]) AS scale,
    roundBankers(kolmogorovSmirnovTest('two-sided', 'exact')(v * scale, g).1, 6),
    roundBankers(kolmogorovSmirnovTest('two-sided', 'exact')(v * scale, g).2, 6),
    roundBankers(kolmogorovSmirnovTest('less', 'exact')(v * scale, g).1, 6),
    roundBankers(kolmogorovSmirnovTest('greater', 'exact')(v * scale, g).1, 6),
    roundBankers(kolmogorovSmirnovTest('two-sided', 'asymptotic')(v * scale, g).1, 6)
FROM values('v Float64, g UInt8', (1, 0), (2, 0), (3, 0), (4, 1), (5, 1), (6, 1))
GROUP BY scale
ORDER BY scale;

-- Equal values are still ties: x = {1e-9, 2e-9}, y = {2e-9, 3e-9} has D = 1/2, and the repeated 2e-9 is one step.
SELECT
    roundBankers(kolmogorovSmirnovTest('two-sided', 'exact')(v, g).1, 6),
    roundBankers(kolmogorovSmirnovTest('two-sided', 'exact')(v, g).2, 6)
FROM values('v Float64, g UInt8', (1e-9, 0), (2e-9, 0), (2e-9, 1), (3e-9, 1));
