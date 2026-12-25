-- Tags: no-fasttest
-- Tag no-fasttest: requires PocketFFT.

SELECT seriesPeriodDetectFFT(arrayFlatten(arrayWithConstant(16, [6, 5, 6, -5])));
SELECT seriesPeriodDetectFFT(arrayMap(n -> 10 * cos(2 * pi() * n / 8) + 6 * if(n % 2 = 0, 1, -1), range(64)));

-- A pure Nyquist signal still has period 2.
SELECT seriesPeriodDetectFFT([1, -1, 1, -1]);

-- For odd lengths the last bin must retain its full weight to beat the first bin.
SELECT seriesPeriodDetectFFT(arrayMap(n -> 10 * cos(2 * pi() * 4 * n / 9) + 6 * cos(2 * pi() * n / 9), range(9)));

-- Compare amplitudes: a period-four component of amplitude 5 and an alternating component of amplitude 4.
SELECT seriesPeriodDetectFFT([9, -4, -1, -4]);

-- The squares of large or tiny bin components must not overflow to infinity or underflow to zero.
SELECT seriesPeriodDetectFFT([9e153, -4e153, -1e153, -4e153]);
SELECT seriesPeriodDetectFFT([9e-170, -4e-170, -1e-170, -4e-170]);
SELECT seriesPeriodDetectFFT(arrayMap(x -> x * 1e200, [1, 4, 6, 1, 4, 6, 1, 4, 6, 1, 4, 6]));
SELECT seriesPeriodDetectFFT(arrayMap(x -> x * 1e-200, [1, 4, 6, 1, 4, 6, 1, 4, 6, 1, 4, 6]));

-- The unscaled Nyquist coefficient overflows before it can be halved.
SELECT seriesPeriodDetectFFT([1.35e308, -6e307, -1.5e307, -6e307]);

-- Scaling must not turn FFT round-off of a constant series into a period.
SELECT seriesPeriodDetectFFT(arrayWithConstant(7, 7e-200));
SELECT seriesPeriodDetectFFT(arrayWithConstant(100, 42e-200));
SELECT seriesPeriodDetectFFT(arrayWithConstant(7, 7e200));

-- FFT round-off of a large constant offset must not exceed a weak alternating signal.
SELECT seriesPeriodDetectFFT(arrayFlatten(arrayWithConstant(59, [1.0, 1.0000000000000002])));
SELECT countIf(seriesPeriodDetectFFT(arrayFlatten(arrayWithConstant(number + 2, [1.0, 1.0000000000000002]))) != 2) FROM numbers(200);

-- Removing the offset must not round away small samples next to a large outlier, wherever it is.
WITH arrayConcat([18014398509481984.0, 0., -1., 0.], arrayFlatten(arrayWithConstant(63, [1., 0., -1., 0.]))) AS a
SELECT seriesPeriodDetectFFT(a), seriesPeriodDetectFFT(arrayRotateLeft(a, 1));

-- Large integers must not be rounded before the offset is removed.
WITH toUInt64(9007199254740992) AS x SELECT seriesPeriodDetectFFT([0, 5, 0, 14]), seriesPeriodDetectFFT([x, x + 5, x, x + 14]);
WITH toInt64(-9007199254740992) AS x SELECT seriesPeriodDetectFFT([x, x - 5, x, x - 14]), toTypeName([x, x - 5, x, x - 14]);
SELECT seriesPeriodDetectFFT([18446744073709551614, 18446744073709551615, 18446744073709551614, 18446744073709551615]);
SELECT seriesPeriodDetectFFT([-9223372036854775808, 9223372036854775807, -9223372036854775808, 9223372036854775807]);
