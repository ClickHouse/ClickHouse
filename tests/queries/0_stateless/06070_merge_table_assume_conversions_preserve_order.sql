-- Tags: shard

-- A `Merge` table over `Distributed` children whose time column narrows from `DateTime64(9)` to the
-- declared `DateTime64(3)`. That conversion can collapse distinct values, so by default the children only
-- return their columns: they neither filter nor sort, and the initiator does both over every row.
-- `merge_table_assume_conversions_preserve_order` asserts that every value survives the conversion - here
-- every value is a whole minute - so the children process the query again, and the answers stay the same.

DROP TABLE IF EXISTS t_ns;
DROP TABLE IF EXISTS t_ms;
DROP TABLE IF EXISTS dist_ns;
DROP TABLE IF EXISTS dist_ms;
DROP TABLE IF EXISTS m_logs;

CREATE TABLE t_ns (ts DateTime64(9, 'UTC'), cluster String) ENGINE = MergeTree ORDER BY (ts, cluster);
CREATE TABLE t_ms (ts DateTime64(3, 'UTC'), cluster String) ENGINE = MergeTree ORDER BY (ts, cluster);
INSERT INTO t_ns SELECT toDateTime64('2026-01-01 00:00:00', 9, 'UTC') + toIntervalMinute(number), if(number % 2, 'a', 'b') FROM numbers(1000);
INSERT INTO t_ms SELECT toDateTime64('2026-02-01 00:00:00', 3, 'UTC') + toIntervalMinute(number), if(number % 2, 'a', 'b') FROM numbers(1000);
CREATE TABLE dist_ns AS t_ns ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_ns);
CREATE TABLE dist_ms AS t_ms ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_ms);
CREATE TABLE m_logs (ts DateTime64(3, 'UTC'), cluster String) ENGINE = Merge(currentDatabase(), '^dist_(ns|ms)$');

SELECT '-- default: the children only return their columns, so the initiator does not merge sorted streams';
SELECT count() FROM (EXPLAIN PLAN sorting = 1 SELECT ts FROM m_logs ORDER BY ts DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() FROM m_logs WHERE ts >= '2026-01-01 08:00:00' AND cluster = 'a';
SELECT count() FROM m_logs WHERE ts >= '2026-01-01 08:00:00' SETTINGS additional_table_filters = {'m_logs': 'cluster = \'a\''};
SELECT ts FROM m_logs WHERE cluster = 'a' ORDER BY ts DESC LIMIT 2;
SELECT DISTINCT toStartOfDay(ts) AS d FROM m_logs ORDER BY d;

SELECT '-- assumed: the children process the query, and every answer is the same';
SET merge_table_assume_conversions_preserve_order = 1;
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT ts FROM m_logs ORDER BY ts DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() FROM m_logs WHERE ts >= '2026-01-01 08:00:00' AND cluster = 'a';
SELECT count() FROM m_logs WHERE ts >= '2026-01-01 08:00:00' SETTINGS additional_table_filters = {'m_logs': 'cluster = \'a\''};
SELECT ts FROM m_logs WHERE cluster = 'a' ORDER BY ts DESC LIMIT 2;
SELECT DISTINCT toStartOfDay(ts) AS d FROM m_logs ORDER BY d;
SELECT count() FROM m_logs;

DROP TABLE m_logs;
DROP TABLE dist_ms;
DROP TABLE dist_ns;
DROP TABLE t_ms;
DROP TABLE t_ns;
