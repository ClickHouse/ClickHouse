-- Signed integer arguments are accepted like unsigned and floating-point ones.
SELECT min(x) >= -1, max(x) <= 1, countIf(x < 0) > 0 FROM (SELECT randUniform(-1, 1) AS x FROM numbers(1000));
SELECT min(x) >= -10, max(x) <= -5 FROM (SELECT randUniform(toInt64(-10), toInt32(-5)) AS x FROM numbers(1000));
SELECT abs(avg(x) + 10) < 0.2 FROM (SELECT randNormal(-10, 1) AS x FROM numbers(10000));
SELECT DISTINCT randBernoulli(toInt8(1)) FROM numbers(10);
SELECT DISTINCT randBinomial(toInt8(5), 1) FROM numbers(10);
SELECT count() FROM (SELECT randLogNormal(-1, toInt8(1)), randExponential(toInt16(2)), randChiSquared(toInt32(3)), randStudentT(toInt64(4)), randFisherF(toInt8(5), toInt16(6)), randNegativeBinomial(toInt32(3), 0.5), randPoisson(toInt64(10)) FROM numbers(10));
SELECT number, sin(sqrt(number)), randUniform(-1, 1) FROM numbers(1000) FORMAT Null;

-- A negative value is rejected, for the unsigned parameters too instead of wrapping around.
SELECT randUniform(1, -1); -- { serverError BAD_ARGUMENTS }
SELECT randExponential(-1); -- { serverError BAD_ARGUMENTS }
SELECT randBinomial(-1, 0.5); -- { serverError BAD_ARGUMENTS }
SELECT randBinomial(-1, 1) SETTINGS max_rand_distribution_trials = 0; -- { serverError BAD_ARGUMENTS }
SELECT randNegativeBinomial(-1, 0.5); -- { serverError BAD_ARGUMENTS }
SELECT randPoisson(-1); -- { serverError BAD_ARGUMENTS }
