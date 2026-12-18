-- Pin all four statistics for zero-success samples in both pooling modes.
-- Expected values use the normal distribution and the unpooled CI variance.
WITH
    proportionsZTest(0, 10, 100, 100, 0.95, 'unpooled') AS unpooled_x,
    proportionsZTest(10, 0, 100, 100, 0.95, 'unpooled') AS unpooled_y,
    proportionsZTest(0, 10, 100, 100, 0.95, 'pooled') AS pooled_x,
    proportionsZTest(10, 0, 100, 100, 0.95, 'pooled') AS pooled_y
SELECT
    abs(tupleElement(unpooled_x, 1) - (-3.333333333333333)) < 1e-10
    AND abs(tupleElement(unpooled_x, 2) - (0.0008581206663936744)) < 1e-10
    AND abs(tupleElement(unpooled_x, 3) - (-0.15879891953620162)) < 1e-10
    AND abs(tupleElement(unpooled_x, 4) - (-0.04120108046379838)) < 1e-10
    AND abs(tupleElement(unpooled_y, 1) - (3.333333333333333)) < 1e-10
    AND abs(tupleElement(unpooled_y, 2) - (0.0008581206663936744)) < 1e-10
    AND abs(tupleElement(unpooled_y, 3) - (0.04120108046379838)) < 1e-10
    AND abs(tupleElement(unpooled_y, 4) - (0.15879891953620162)) < 1e-10
    AND abs(tupleElement(pooled_x, 1) - (-3.244428422615251)) < 1e-10
    AND abs(tupleElement(pooled_x, 2) - (0.0011768659106247378)) < 1e-10
    AND abs(tupleElement(pooled_x, 3) - (-0.15879891953620162)) < 1e-10
    AND abs(tupleElement(pooled_x, 4) - (-0.04120108046379838)) < 1e-10
    AND abs(tupleElement(pooled_y, 1) - (3.244428422615251)) < 1e-10
    AND abs(tupleElement(pooled_y, 2) - (0.0011768659106247378)) < 1e-10
    AND abs(tupleElement(pooled_y, 3) - (0.04120108046379838)) < 1e-10
    AND abs(tupleElement(pooled_y, 4) - (0.15879891953620162)) < 1e-10;

-- A 100% confidence level must return NaNs instead of reaching quantile(0).
WITH
    proportionsZTest(0, 10, 100, 100, 1.0, 'unpooled') AS unpooled,
    proportionsZTest(0, 10, 100, 100, 1.0, 'pooled') AS pooled
SELECT
    isNaN(tupleElement(unpooled, 1))
    AND isNaN(tupleElement(unpooled, 2))
    AND isNaN(tupleElement(unpooled, 3))
    AND isNaN(tupleElement(unpooled, 4))
    AND isNaN(tupleElement(pooled, 1))
    AND isNaN(tupleElement(pooled, 2))
    AND isNaN(tupleElement(pooled, 3))
    AND isNaN(tupleElement(pooled, 4));
