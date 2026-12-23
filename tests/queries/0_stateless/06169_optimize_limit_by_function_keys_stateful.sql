-- A stateful function in LIMIT BY, GROUP BY or ORDER BY must not be removed as a function of other keys:
-- timeSeriesStoreTags fills the per-query tags collector read by timeSeriesIdToGroup and timeSeriesIdToTags.
-- Each query runs with the optimization enabled and disabled; both must give the same result.

DROP TABLE IF EXISTS t_ts;
DROP TABLE IF EXISTS t_ts_dst;

CREATE TABLE t_ts (a UInt8) ENGINE = Memory;
INSERT INTO t_ts VALUES (1), (1), (2), (2);

SELECT 'LIMIT BY';
SELECT a, timeSeriesExtractTag(timeSeriesIdToGroup(a), 'env') AS env
FROM (SELECT a FROM t_ts ORDER BY a LIMIT 1 BY a, timeSeriesStoreTags(a, [('env', 'dev')]))
ORDER BY a
SETTINGS optimize_limit_by_function_keys = 1;
SELECT a, timeSeriesExtractTag(timeSeriesIdToGroup(a), 'env') AS env
FROM (SELECT a FROM t_ts ORDER BY a LIMIT 1 BY a, timeSeriesStoreTags(a, [('env', 'dev')]))
ORDER BY a
SETTINGS optimize_limit_by_function_keys = 0;

CREATE TABLE t_ts_dst (a UInt8, env Nullable(String)) ENGINE = Memory;
INSERT INTO t_ts_dst
SELECT a, timeSeriesExtractTag(timeSeriesIdToGroup(a), 'env')
FROM (SELECT a FROM t_ts ORDER BY a LIMIT 1 BY a, timeSeriesStoreTags(a, [('env', 'dev')]))
SETTINGS optimize_limit_by_function_keys = 1;
SELECT * FROM t_ts_dst ORDER BY a;

SELECT 'LIMIT BY, nested';
SELECT a, timeSeriesIdToTags(a)
FROM (SELECT a FROM t_ts ORDER BY a LIMIT 1 BY a, hex(timeSeriesStoreTags(a, [('env', 'dev')])))
ORDER BY a
SETTINGS optimize_limit_by_function_keys = 1;
SELECT a, timeSeriesIdToTags(a)
FROM (SELECT a FROM t_ts ORDER BY a LIMIT 1 BY a, hex(timeSeriesStoreTags(a, [('env', 'dev')])))
ORDER BY a
SETTINGS optimize_limit_by_function_keys = 0;

SELECT 'GROUP BY';
SELECT a, timeSeriesIdToTags(a)
FROM (SELECT a FROM t_ts GROUP BY a, timeSeriesStoreTags(a, [('env', 'dev')]))
ORDER BY a
SETTINGS optimize_group_by_function_keys = 1;
SELECT a, timeSeriesIdToTags(a)
FROM (SELECT a FROM t_ts GROUP BY a, timeSeriesStoreTags(a, [('env', 'dev')]))
ORDER BY a
SETTINGS optimize_group_by_function_keys = 0;

SELECT 'GROUP BY, nested';
SELECT a, timeSeriesIdToTags(a)
FROM (SELECT a FROM t_ts GROUP BY a, hex(timeSeriesStoreTags(a, [('env', 'dev')])))
ORDER BY a
SETTINGS optimize_group_by_function_keys = 1;
SELECT a, timeSeriesIdToTags(a)
FROM (SELECT a FROM t_ts GROUP BY a, hex(timeSeriesStoreTags(a, [('env', 'dev')])))
ORDER BY a
SETTINGS optimize_group_by_function_keys = 0;

-- https://github.com/ClickHouse/ClickHouse/issues/136267
SELECT 'ORDER BY';
SELECT id, timeSeriesIdToTags(id)
FROM (SELECT id FROM values('id UInt64, tags Array(Tuple(String, String))', (1, [('k', 'v')])) ORDER BY id, tags, timeSeriesStoreTags(id, tags))
SETTINGS optimize_redundant_functions_in_order_by = 1;
SELECT id, timeSeriesIdToTags(id)
FROM (SELECT id FROM values('id UInt64, tags Array(Tuple(String, String))', (1, [('k', 'v')])) ORDER BY id, tags, timeSeriesStoreTags(id, tags))
SETTINGS optimize_redundant_functions_in_order_by = 0;

SELECT 'ORDER BY, nested';
SELECT id, timeSeriesIdToTags(id)
FROM (SELECT id FROM values('id UInt64, tags Array(Tuple(String, String))', (1, [('k', 'v')])) ORDER BY id, tags, hex(timeSeriesStoreTags(id, tags)))
SETTINGS optimize_redundant_functions_in_order_by = 1;
SELECT id, timeSeriesIdToTags(id)
FROM (SELECT id FROM values('id UInt64, tags Array(Tuple(String, String))', (1, [('k', 'v')])) ORDER BY id, tags, hex(timeSeriesStoreTags(id, tags)))
SETTINGS optimize_redundant_functions_in_order_by = 0;

DROP TABLE t_ts;
DROP TABLE t_ts_dst;
