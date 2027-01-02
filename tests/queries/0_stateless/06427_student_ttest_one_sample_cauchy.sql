-- Two observations give one degree of freedom (Cauchy distribution).
SELECT
    abs(small.2 - (1 - 2 * atan(1e-8) / pi())) < 1e-15,
    abs(large.2 / (2 * atan(1e-155) / pi()) - 1) < 1e-14,
    large.2 = opposite.2,
    centered.2 = 1
FROM
(
    SELECT
        studentTTestOneSample(number * 2. - 1., 1e-8) AS small,
        studentTTestOneSample(number * 2. - 1., 1e155) AS large,
        studentTTestOneSample(number * 2. - 1., -1e155) AS opposite,
        studentTTestOneSample(number * 2. - 1., 0.) AS centered
    FROM numbers(2)
);
