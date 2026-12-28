-- Planning a `GROUP BY ... ORDER BY ... LIMIT` over a table whose missing column has a default with `x IN table`
-- only inspects the default: it must not build the set, which would read the table outside the reading query.

SET enable_parallel_replicas = 0;
SET optimize_aggregation_in_order = 0;
SET enable_group_by_top_k_optimization = 1;
SET enable_group_by_top_k_dynamic_filtering = 1;

DROP TABLE IF EXISTS keys_06503;
DROP TABLE IF EXISTS t_06503;

CREATE TABLE keys_06503 (p UInt64) ENGINE = MergeTree ORDER BY p;
INSERT INTO keys_06503 VALUES (1), (2);
CREATE TABLE t_06503 (p UInt64) ENGINE = MergeTree ORDER BY p;
INSERT INTO t_06503 SELECT number FROM numbers(10);
ALTER TABLE t_06503 ADD COLUMN f UInt8 DEFAULT p IN keys_06503;

SELECT count() > 0 FROM (EXPLAIN PLAN SELECT p, sum(f) FROM t_06503 GROUP BY p ORDER BY p LIMIT 3) SETTINGS log_comment = '06503_explain';
SELECT p, sum(f) FROM t_06503 GROUP BY p ORDER BY p LIMIT 3 SETTINGS log_comment = '06503_select';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['SetsBuiltFromSubquery'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06503_explain', '06503_select')
ORDER BY log_comment;

DROP TABLE t_06503;
DROP TABLE keys_06503;
