WITH multiIf(number < 4, 0, number < 7, 1, toUInt128('18446744073709551616')) AS i, number >= 4 AS expected
SELECT
    studentTTest(number, i) = studentTTest(number, expected),
    welchTTest(number, i) = welchTTest(number, expected),
    meanZTest(1., 1., 0.95)(number, i) = meanZTest(1., 1., 0.95)(number, expected),
    mannWhitneyUTest(number, i) = mannWhitneyUTest(number, expected),
    kolmogorovSmirnovTest(number, i) = kolmogorovSmirnovTest(number, expected)
FROM numbers(10)
SETTINGS max_threads = 1;

WITH multiIf(number < 4, 0, number < 7, 1, toInt256('-340282366920938463463374607431768211456')) AS i, number >= 4 AS expected
SELECT
    studentTTest(number, i) = studentTTest(number, expected),
    welchTTest(number, i) = welchTTest(number, expected),
    meanZTest(1., 1., 0.95)(number, i) = meanZTest(1., 1., 0.95)(number, expected),
    mannWhitneyUTest(number, i) = mannWhitneyUTest(number, expected),
    kolmogorovSmirnovTest(number, i) = kolmogorovSmirnovTest(number, expected)
FROM numbers(10)
SETTINGS max_threads = 1;

WITH if(number < 4, 0.5, 1.0) AS i, number >= 4 AS expected
SELECT
    studentTTest(number, i) = studentTTest(number, expected),
    welchTTest(number, i) = welchTTest(number, expected),
    meanZTest(1., 1., 0.95)(number, i) = meanZTest(1., 1., 0.95)(number, expected),
    mannWhitneyUTest(number, i) = mannWhitneyUTest(number, expected),
    kolmogorovSmirnovTest(number, i) = kolmogorovSmirnovTest(number, expected)
FROM numbers(10)
SETTINGS max_threads = 1;
