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
