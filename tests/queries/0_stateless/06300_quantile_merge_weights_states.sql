-- Merging many reservoir states must weight each state by its number of values.
DROP TABLE IF EXISTS daily;
CREATE TABLE daily (day UInt32, s50 AggregateFunction(quantile(0.5), Float64), s10 AggregateFunction(quantile(0.1), Float64)) ENGINE = Memory;
INSERT INTO daily SELECT intDiv(number, 100000) AS day, quantileState(0.5)(toFloat64(number)), quantileState(0.1)(toFloat64(number))
FROM numbers(64 * 100000) GROUP BY day ORDER BY day;
-- value / (n * 100000) is the true rank of the answer.
SELECT n, abs(quantileMerge(0.5)(s50) / (n * 100000) - 0.5) < 0.03, abs(quantileMerge(0.1)(s10) / (n * 100000) - 0.1) < 0.02
FROM daily ARRAY JOIN [16, 64] AS n WHERE day < n GROUP BY n ORDER BY n SETTINGS max_threads = 1;
-- Many merges of a small state into a much larger one, where most merges replace no sample.
SELECT abs(quantileMerge(0.05)(s) - 5000) < 2000, abs(quantileMerge(0.5)(s) - 14444) < 1500
FROM (SELECT quantileState(number) AS s1, quantileState(10000 + number) AS s2 FROM numbers(10000))
ARRAY JOIN [s1, s2] AS s, [100000, 900000] AS cnt
ARRAY JOIN range(cnt) AS r
SETTINGS max_threads = 1;
DROP TABLE daily;
