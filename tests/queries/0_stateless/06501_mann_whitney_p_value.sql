-- The reference probabilities are from scipy.stats.mannwhitneyu(method='asymptotic').
-- Use relative error for small nonzero p-values; a fixed absolute error accepts an incorrect zero.
WITH
    mannWhitneyUTest(number, number >= 50) AS two_sided,
    mannWhitneyUTest('two-sided', 0)(number, number >= 50) AS uncorrected,
    mannWhitneyUTest('less')(number, number >= 50) AS less_result,
    mannWhitneyUTest('greater')(number, number >= 50) AS greater_result,
    mannWhitneyUTest('greater')(number, number < 50) AS swapped_greater,
    mannWhitneyUTest('less')(number, number < 50) AS swapped_less,
    mannWhitneyUTest('two-sided')(number, number < 50) AS swapped_two_sided,
    mannWhitneyUTest('two-sided', 0)(number, number < 50) AS swapped_uncorrected,
    mannWhitneyUTest('less', 0)(number, number >= 50) AS less_uncorrected,
    mannWhitneyUTest('greater', 0)(number, number >= 50) AS greater_uncorrected,
    mannWhitneyUTest('greater', 0)(number, number < 50) AS swapped_greater_uncorrected,
    mannWhitneyUTest('less', 0)(number, number < 50) AS swapped_less_uncorrected
SELECT
    'separated',
    two_sided.1 = 0,
    abs(two_sided.2 / 7.066071930388932e-18 - 1) < 1e-12,
    abs(uncorrected.2 / 6.856641447475644e-18 - 1) < 1e-12,
    abs(less_result.2 / 3.533035965194466e-18 - 1) < 1e-12,
    greater_result.2 = 1,
    swapped_greater.1 = 2500,
    abs(swapped_greater.2 / 3.533035965194466e-18 - 1) < 1e-12,
    swapped_less.2 = 1,
    abs(swapped_two_sided.2 / 7.066071930388932e-18 - 1) < 1e-12,
    abs(swapped_uncorrected.2 / 6.856641447475644e-18 - 1) < 1e-12,
    abs(less_uncorrected.2 / 3.428320723737822e-18 - 1) < 1e-12,
    greater_uncorrected.2 = 1,
    abs(swapped_greater_uncorrected.2 / 3.428320723737822e-18 - 1) < 1e-12,
    swapped_less_uncorrected.2 = 1
FROM numbers(100);

-- The larger of the two U statistics is exactly its null mean.
WITH
    mannWhitneyUTest(x, g) AS two_sided,
    mannWhitneyUTest('two-sided', 0)(x, g) AS uncorrected,
    mannWhitneyUTest('less')(x, g) AS less_result,
    mannWhitneyUTest('greater')(x, g) AS greater_result,
    mannWhitneyUTest('less', 0)(x, g) AS less_uncorrected,
    mannWhitneyUTest('greater', 0)(x, g) AS greater_uncorrected
SELECT
    'centered',
    two_sided.1 = 2,
    two_sided.2 = 1,
    uncorrected.2 = 1,
    abs(less_result.2 - 0.6507323208483307) < 1e-12,
    abs(greater_result.2 - 0.6507323208483307) < 1e-12,
    less_uncorrected.2 = 0.5,
    greater_uncorrected.2 = 0.5
FROM VALUES('x Float64, g UInt8', (1, 0), (4, 0), (2, 1), (3, 1));

WITH
    mannWhitneyUTest(x, g) AS two_sided,
    mannWhitneyUTest('two-sided', 0)(x, g) AS uncorrected,
    mannWhitneyUTest('less')(x, g) AS less_result,
    mannWhitneyUTest('greater')(x, g) AS greater_result
SELECT
    'ties',
    two_sided.1 = 6,
    abs(two_sided.2 - 0.6552321995577775) < 1e-12,
    abs(uncorrected.2 - 0.551615850514144) < 1e-12,
    abs(less_result.2 - 0.3276160997788887) < 1e-12,
    abs(greater_result.2 - 0.7716149056582081) < 1e-12
FROM VALUES('x Float64, g UInt8', (1, 0), (1, 0), (3, 0), (5, 0), (2, 1), (3, 1), (3, 1), (4, 1));

-- Unequal sample sizes and half-integer U: the continuity correction places
-- the two-sided statistic exactly at its null mean. Check both sample orders.
WITH
    mannWhitneyUTest(x, sample) AS two_sided,
    mannWhitneyUTest('two-sided', 0)(x, sample) AS uncorrected,
    mannWhitneyUTest('less')(x, sample) AS less_result,
    mannWhitneyUTest('greater')(x, sample) AS greater_result,
    mannWhitneyUTest('less', 0)(x, sample) AS less_uncorrected,
    mannWhitneyUTest('greater', 0)(x, sample) AS greater_uncorrected
SELECT
    'half tie',
    swapped,
    two_sided.1 = if(swapped, 5.5, 6.5),
    two_sided.2 = 1,
    abs(uncorrected.2 - 0.8230632737581215) < 1e-12,
    abs(less_result.2 - if(swapped, 0.5, 0.6726395769907115)) < 1e-12,
    abs(greater_result.2 - if(swapped, 0.6726395769907115, 0.5)) < 1e-12,
    abs(less_uncorrected.2 - if(swapped, 0.41153163687906075, 0.5884683631209393)) < 1e-12,
    abs(greater_uncorrected.2 - if(swapped, 0.5884683631209393, 0.41153163687906075)) < 1e-12
FROM
(
    SELECT x, g != swapped AS sample, swapped
    FROM VALUES('x Float64, g UInt8', (1, 0), (1, 0), (2, 0), (1, 1), (1, 1), (1, 1), (2, 1))
    CROSS JOIN (SELECT toUInt8(number) AS swapped FROM numbers(2))
)
GROUP BY swapped
ORDER BY swapped;

-- Preserve the existing behavior when all observations are identical.
WITH
    mannWhitneyUTest(x, g) AS two_sided,
    mannWhitneyUTest('two-sided', 0)(x, g) AS uncorrected,
    mannWhitneyUTest('less')(x, g) AS less_result,
    mannWhitneyUTest('greater')(x, g) AS greater_result,
    mannWhitneyUTest('less', 0)(x, g) AS less_uncorrected,
    mannWhitneyUTest('greater', 0)(x, g) AS greater_uncorrected
SELECT
    'constant',
    two_sided.1 = 2,
    two_sided.2 = 1,
    uncorrected.2 = 1,
    less_result.2 = 0.5,
    greater_result.2 = 0.5,
    less_uncorrected.2 = 0.5,
    greater_uncorrected.2 = 0.5
FROM VALUES('x Float64, g UInt8', (1, 0), (1, 0), (1, 1), (1, 1));

WITH mannWhitneyUTestMerge(s) AS merged
SELECT 'merged', merged.1 = 0, abs(merged.2 / 7.066071930388932e-18 - 1) < 1e-12
FROM
(
    SELECT mannWhitneyUTestState(number, number >= 50) AS s
    FROM numbers(100)
    GROUP BY number % 2
);
