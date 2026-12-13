-- A stateful function in LIMIT BY must not be removed as a function of other keys:
-- timeSeriesStoreTags fills the per-query tags collector read by timeSeriesIdToGroup.

SET enable_analyzer = 1;
SET optimize_limit_by_function_keys = 1;

DROP TABLE IF EXISTS t_ts;
DROP TABLE IF EXISTS t_ts_dst;

CREATE TABLE t_ts (a UInt8) ENGINE = Memory;
INSERT INTO t_ts VALUES (1), (1), (2), (2);

SELECT a, timeSeriesExtractTag(timeSeriesIdToGroup(a), 'env') AS env
FROM (SELECT a FROM t_ts ORDER BY a LIMIT 1 BY a, timeSeriesStoreTags(a, [('env', 'dev')]))
ORDER BY a;

CREATE TABLE t_ts_dst (a UInt8, env Nullable(String)) ENGINE = Memory;
INSERT INTO t_ts_dst
SELECT a, timeSeriesExtractTag(timeSeriesIdToGroup(a), 'env')
FROM (SELECT a FROM t_ts ORDER BY a LIMIT 1 BY a, timeSeriesStoreTags(a, [('env', 'dev')]));
SELECT * FROM t_ts_dst ORDER BY a;

DROP TABLE t_ts;
DROP TABLE t_ts_dst;
