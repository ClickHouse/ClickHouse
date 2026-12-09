-- The HyperLogLog estimate used to jump by about +2.4% at 2.5 * 2^K distinct values, where it switched from LinearCounting to the raw
-- estimate (K = 17 had a bias table and no jump, `uniqHLL12` is K = 12). Many groups of exactly that size are averaged, so that
-- the check is far above the noise of one sketch (1.04 / sqrt(2^K) = 1.6% for K = 12, divided by sqrt(400) = 0.08%) and far below the 2.4% jump.

SELECT 'uniqCombined(12)', abs(avg(u) / 10240 - 1) < 0.01 FROM (SELECT uniqCombined(12)(number) AS u FROM numbers(10240 * 400) GROUP BY intDiv(number, 10240));
SELECT 'uniqCombined64(12)', abs(avg(u) / 10240 - 1) < 0.01 FROM (SELECT uniqCombined64(12)(number) AS u FROM numbers(10240 * 400) GROUP BY intDiv(number, 10240));
SELECT 'uniqHLL12', abs(avg(u) / 10240 - 1) < 0.01 FROM (SELECT uniqHLL12(number) AS u FROM numbers(10240 * 400) GROUP BY intDiv(number, 10240));
SELECT 'uniqCombined(14)', abs(avg(u) / 40960 - 1) < 0.01 FROM (SELECT uniqCombined(14)(number) AS u FROM numbers(40960 * 100) GROUP BY intDiv(number, 40960));
