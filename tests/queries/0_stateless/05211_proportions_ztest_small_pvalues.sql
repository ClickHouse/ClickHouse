-- The two-sided normal tail is representable even when 1 - CDF rounds to zero.
-- Both cases use nonzero successes so the fix works independently of PR #119709.
WITH
    proportionsZTest(1, 100, 1000, 1000, 0.95, 'unpooled') AS unpooled,
    proportionsZTest(1, 100, 1000, 1000, 0.95, 'pooled') AS pooled,
    proportionsZTest(10, 20, 100, 100, 0.95, 'unpooled') AS ordinary
SELECT
    abs(tupleElement(unpooled, 2) / 3.1199651357027197e-25 - 1) < 1e-10
    AND abs(tupleElement(pooled, 2) / 5.0171125858879616e-24 - 1) < 1e-10
    AND abs(tupleElement(ordinary, 2) - 0.04550026389635839) < 1e-12;
