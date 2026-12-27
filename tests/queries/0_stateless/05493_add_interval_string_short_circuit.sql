-- A String argument of addDays is parsed per row, so the rows rejected by a short-circuit condition must not reach it.

DROP TABLE IF EXISTS t_add_interval_log;
DROP TABLE IF EXISTS t_add_interval_mt;

CREATE TABLE t_add_interval_log (k UInt64, ds String, nds Nullable(String), lcds LowCardinality(String)) ENGINE = Log;
INSERT INTO t_add_interval_log SELECT number, if(number % 10 = 0, 'x', '2020-01-01') AS s, s, s FROM numbers(100000);

SELECT sum(ds != 'x' AND addDays(ds, 1) > toDateTime('2000-01-01')) FROM t_add_interval_log;
SELECT sum(if(ds != 'x', addDays(ds, 1) > toDateTime('2000-01-01'), 0)) FROM t_add_interval_log;
-- Nullable and LowCardinality arguments.
SELECT sum(nds != 'x' AND addDays(nds, 1) > toDateTime('2000-01-01')) FROM t_add_interval_log;
SELECT sum(if(lcds != 'x', subtractDays(lcds, 1) > toDateTime('2000-01-01'), 0)) FROM t_add_interval_log;

-- A delta that does not fit Int64, and ticks scaled with an overflow check, throw for the rejected rows too.
SELECT sum(number % 10 != 0 AND addDays(toDate('2020-01-01'), if(number % 10 = 0, 1e30, 1)) > toDate('2000-01-01')) FROM numbers(100000);
SELECT sum(number % 10 != 0 AND addDays(toDate('2020-01-01'), if(number % 10 = 0, toUInt64(18446744073709551615), toUInt64(1))) > toDate('2000-01-01')) FROM numbers(100000);
SELECT sum(number % 10 != 0 AND addMilliseconds(toDateTime('2020-01-01'), if(number % 10 = 0, toInt64(9223372036854775807), toInt64(1))) > toDateTime('2000-01-01')) FROM numbers(100000);
SELECT sum(number % 10 != 0 AND addMilliseconds(if(number % 10 = 0, toDateTime64('2262-04-11 23:47:16', 9, 'UTC'), toDateTime64('2020-01-01', 9, 'UTC')), toInt32(1000)) > toDateTime('2000-01-01')) FROM numbers(100000);
SELECT sum(number % 10 != 0 AND addSeconds(toDateTime64('2020-01-01', 9), if(number % 10 = 0, toInt64(10000000000), toInt64(1))) > toDateTime('2000-01-01')) FROM numbers(100000);
-- A LowCardinality delta: the dictionary value of the rejected rows is not evaluated.
SELECT sum(if(delta < 10, addDays(toDate('2020-01-01'), delta) > toDate('2000-01-01'), 0))
FROM (SELECT toLowCardinality(if(number % 10 = 0, toUInt64(18446744073709551615), toUInt64(1))) AS delta FROM numbers(100000));

-- A NULL argument returns NULL without the arity check, so a call with one argument is valid.
SELECT sum(number > 0 AND (number IS DISTINCT FROM subtractHours(materialize(NULL)))) FROM numbers(3);

CREATE TABLE t_add_interval_mt (k UInt64, ds String) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_add_interval_mt SELECT number, if(number % 10 = 0, 'x', '2020-01-01') FROM numbers(100000);

SELECT count() FROM t_add_interval_mt PREWHERE ds != 'x' AND addDays(ds, 1) > toDateTime('2000-01-01')
SETTINGS enable_multiple_prewhere_read_steps = 1;
SELECT count() FROM t_add_interval_mt PREWHERE ds != 'x' AND addDays(ds, 1) > toDateTime('2000-01-01')
SETTINGS enable_multiple_prewhere_read_steps = 0;

-- Time64 ticks, and a UInt64 or floating-point delta of subtract*, which negates it.
SELECT sum(number % 10 != 0 AND addSeconds(toTime64('00:00:00', 9), if(number % 10 = 0, toInt64(10000000000), toInt64(1))) > toTime64('00:00:00', 9)) FROM numbers(100000);
SELECT sum(number % 10 != 0 AND subtractDays(toDate('2020-01-01'), if(number % 10 = 0, toUInt64(18446744073709551615), toUInt64(1))) > toDate('2000-01-01')) FROM numbers(100000);
SELECT sum(number % 10 != 0 AND subtractDays(toDate('2020-01-01'), if(number % 10 = 0, 1e30, 1)) > toDate('2000-01-01')) FROM numbers(100000);

-- `+`/`-` with an interval or a number, `dateAdd`, `addDate`/`subDate` and arrays answer like the function they call.
SELECT sum(ds != 'x' AND ds + INTERVAL 1 DAY > toDateTime('2000-01-01')) FROM t_add_interval_log;
SELECT sum(if(ds != 'x', INTERVAL 1 DAY + ds > toDateTime('2000-01-01'), 0)) FROM t_add_interval_log;
SELECT sum(if(nds != 'x', dateAdd(DAY, 1, nds) > toDateTime('2000-01-01'), 0)) FROM t_add_interval_log;
SELECT sum(lcds != 'x' AND lcds - INTERVAL 1 DAY > toDateTime('2000-01-01')) FROM t_add_interval_log;
SELECT sum(if(ds != 'x', addDate(ds, INTERVAL 1 DAY) > toDateTime('2000-01-01'), 0)) FROM t_add_interval_log;
SELECT sum(lcds != 'x' AND subDate(lcds, INTERVAL 1 DAY) > toDateTime('2000-01-01')) FROM t_add_interval_log;
SELECT sum(number % 10 != 0 AND if(number % 10 = 0, toDateTime64('2262-04-11 23:47:16', 9, 'UTC'), toDateTime64('2020-01-01', 9, 'UTC')) + INTERVAL 1000 MILLISECOND > toDateTime('2000-01-01')) FROM numbers(100000);
SELECT sum(number % 10 != 0 AND toTime64('00:00:00', 9) + if(number % 10 = 0, INTERVAL 10000000000 SECOND, INTERVAL 1 SECOND) > toTime64('00:00:00', 9)) FROM numbers(100000);
SELECT sum(if(delta < 10, toDate('2020-01-01') - delta > toDate('2000-01-01'), 0))
FROM (SELECT toLowCardinality(if(number % 10 = 0, toUInt64(18446744073709551615), toUInt64(1))) AS delta FROM numbers(100000));
SELECT sum(number % 10 != 0 AND [if(number % 10 = 0, 'x', '2020-01-01')] + [INTERVAL 1 DAY] = [toDateTime('2020-01-02')]) FROM numbers(100000);
SELECT count() FROM t_add_interval_mt PREWHERE ds != 'x' AND ds + INTERVAL 1 DAY > toDateTime('2000-01-01')
SETTINGS enable_multiple_prewhere_read_steps = 1;
SELECT count() FROM t_add_interval_mt PREWHERE ds != 'x' AND ds + INTERVAL 1 DAY > toDateTime('2000-01-01')
SETTINGS enable_multiple_prewhere_read_steps = 0;
SELECT count() FROM t_add_interval_mt WHERE ds != 'x' AND dateAdd(DAY, 1, ds) > toDateTime('2000-01-01')
SETTINGS query_plan_merge_filters = 0;
-- multiIf with two conditions: one condition is rewritten to if.
SELECT sum(multiIf(ds = 'x', 0, k % 2 = 0, ds + INTERVAL 1 DAY > toDateTime('2000-01-01'), addDate(ds, INTERVAL 1 DAY) > toDateTime('2000-01-01'))) FROM t_add_interval_log;

-- An input that cannot throw stays eager, so the aggregate over `if` is still rewritten to `sumIf`.
SELECT count() > 0 FROM (EXPLAIN QUERY TREE SELECT sum(if(number = 0, 0, materialize(toDate('2020-01-01')) + 1 > toDate('2000-01-01'))) FROM numbers(5))
WHERE explain LIKE '%sumIf%' SETTINGS optimize_rewrite_aggregate_function_with_if = 1, optimize_rewrite_sum_if_to_count_if = 0;
SELECT count() > 0 FROM (EXPLAIN QUERY TREE SELECT sum(if(number = 0, 0, materialize(toDate('2020-01-01')) + INTERVAL 1 DAY > toDate('2000-01-01'))) FROM numbers(5))
WHERE explain LIKE '%sumIf%' SETTINGS optimize_rewrite_aggregate_function_with_if = 1, optimize_rewrite_sum_if_to_count_if = 0;
-- A delta type that the date function rejects resolves as before.
SELECT toTypeName(materialize(toDate('2020-01-01')) + toInt128(1));

DROP TABLE t_add_interval_log;
DROP TABLE t_add_interval_mt;
