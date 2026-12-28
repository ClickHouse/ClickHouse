SET enable_parallel_replicas = 0, serialize_query_plan = 0;
DROP TABLE IF EXISTS t_hint_aggregate;
CREATE TABLE t_hint_aggregate (s String, a String, a_alias String ALIAS a, `hint value` String DEFAULT a) ENGINE = MergeTree ORDER BY s;
INSERT INTO t_hint_aggregate (s, a) VALUES ('x', 'a'), ('y', '');

-- The shard need not read a, but the aggregate state must have the same name on both sides.
SELECT countIf(indexHint(a = 'a')) FROM remote('127.0.0.{1,2}', currentDatabase(), t_hint_aggregate)
SETTINGS prefer_localhost_replica = 1;
SELECT countIf(indexHint(a = 'a')) FROM remote('127.0.0.{1,2}', currentDatabase(), t_hint_aggregate)
SETTINGS prefer_localhost_replica = 0;

SELECT count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_hint_aggregate) GROUP BY indexHint(`hint value` = 'a');

SELECT countIf(indexHint(a_alias = 'a')) FROM remote('127.0.0.{1,2}', currentDatabase(), t_hint_aggregate);
SELECT sum(arraySum(z -> indexHint(a = z), ['a', 'b'])) FROM remote('127.0.0.{1,2}', currentDatabase(), t_hint_aggregate);

DROP TABLE t_hint_aggregate;
