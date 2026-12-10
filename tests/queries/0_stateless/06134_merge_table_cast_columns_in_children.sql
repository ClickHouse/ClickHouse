-- Tags: shard

-- A `Merge` table over `Distributed` children whose time column converts from `DateTime64(9)` to the declared
-- `DateTime64(3)` without preserving the order: distinct values can collapse. By default the children only
-- return their columns, and the initiator evaluates the query. With `merge_table_cast_columns_in_children`
-- the children evaluate it, reading the column as `_CAST(ts, 'DateTime64(3, \'UTC\')')`, so every answer
-- must be the same as without the setting, including over values with digits below the millisecond.

DROP TABLE IF EXISTS t_ns;
DROP TABLE IF EXISTS t_ms;
DROP TABLE IF EXISTS t_alias;
DROP TABLE IF EXISTS dist_ns;
DROP TABLE IF EXISTS dist_ms;
DROP TABLE IF EXISTS dist_alias;
DROP TABLE IF EXISTS m;
DROP TABLE IF EXISTS m_alias;

-- Four values per millisecond in `t_ns`, so the conversion collapses them.
CREATE TABLE t_ns (ts DateTime64(9, 'UTC'), n UInt64, c String) ENGINE = MergeTree ORDER BY (ts, c);
CREATE TABLE t_ms (ts DateTime64(3, 'UTC'), n UInt64, c String) ENGINE = MergeTree ORDER BY (ts, c);
INSERT INTO t_ns SELECT toDateTime64('2026-01-01 00:00:00', 9, 'UTC') + toIntervalNanosecond(number * 250000), number, if(number % 2, 'a', 'b') FROM numbers(1000);
INSERT INTO t_ms SELECT toDateTime64('2026-02-01 00:00:00', 3, 'UTC') + toIntervalMillisecond(number), number + 1000, if(number % 2, 'a', 'b') FROM numbers(1000);
CREATE TABLE dist_ns AS t_ns ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_ns);
CREATE TABLE dist_ms AS t_ms ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_ms);
CREATE TABLE m (ts DateTime64(3, 'UTC'), n UInt64, c String) ENGINE = Merge(currentDatabase(), '^dist_(ns|ms)$');

-- The order-breaking column is an `ALIAS` in the child, which the cast does not cover.
CREATE TABLE t_alias (ts DateTime64(9, 'UTC'), n UInt64, a DateTime64(9, 'UTC') ALIAS ts) ENGINE = MergeTree ORDER BY ts;
INSERT INTO t_alias SELECT toDateTime64('2026-01-01 00:00:00', 9, 'UTC') + toIntervalNanosecond(number * 250000), number FROM numbers(100);
CREATE TABLE dist_alias AS t_alias ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_alias);
CREATE TABLE m_alias (ts DateTime64(9, 'UTC'), n UInt64, a DateTime64(3, 'UTC')) ENGINE = Merge(currentDatabase(), '^dist_alias$');

SELECT '-- default: the children only return their columns';
SET merge_table_cast_columns_in_children = 0;
SELECT 'children process the query';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT ts FROM m ORDER BY ts DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT 'an ALIAS column keeps the default';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT ts FROM m_alias ORDER BY ts DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() FROM m WHERE toString(ts) = '2026-01-01 00:00:00.000';
SELECT count() FROM m WHERE ts = '2026-01-01 00:00:00.000';
SELECT toString(ts), toTypeName(ts) FROM m ORDER BY ts, n LIMIT 3;
SELECT toString(ts) AS s, count() FROM m WHERE ts < '2026-01-01 00:00:00.002' GROUP BY s ORDER BY s;
SELECT DISTINCT ts FROM m ORDER BY ts LIMIT 3;
SELECT uniqExact(ts), min(ts), max(ts) FROM m;
SELECT ts, n FROM m ORDER BY ts, n LIMIT 1 BY ts LIMIT 3;
SELECT ts, n FROM m ORDER BY ts DESC, n DESC LIMIT 3;
SELECT max(cnt) FROM (SELECT count() OVER (PARTITION BY ts) AS cnt FROM m);
SELECT count() FROM m WHERE ts < '2026-01-01 00:00:00.010' SETTINGS additional_table_filters = {'m': 'c = \'a\''};
SELECT count() FROM m;
SELECT count() FROM m WHERE toString(ts) = '2026-01-01 00:00:00.000' SETTINGS enable_analyzer = 0;

SELECT '-- cast: the children evaluate the query in the `Merge` types, and every answer is the same';
SET merge_table_cast_columns_in_children = 1;
SELECT 'children process the query';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT ts FROM m ORDER BY ts DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT 'an ALIAS column keeps the default';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT ts FROM m_alias ORDER BY ts DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() FROM m WHERE toString(ts) = '2026-01-01 00:00:00.000';
SELECT count() FROM m WHERE ts = '2026-01-01 00:00:00.000';
SELECT toString(ts), toTypeName(ts) FROM m ORDER BY ts, n LIMIT 3;
SELECT toString(ts) AS s, count() FROM m WHERE ts < '2026-01-01 00:00:00.002' GROUP BY s ORDER BY s;
SELECT DISTINCT ts FROM m ORDER BY ts LIMIT 3;
SELECT uniqExact(ts), min(ts), max(ts) FROM m;
SELECT ts, n FROM m ORDER BY ts, n LIMIT 1 BY ts LIMIT 3;
SELECT ts, n FROM m ORDER BY ts DESC, n DESC LIMIT 3;
SELECT max(cnt) FROM (SELECT count() OVER (PARTITION BY ts) AS cnt FROM m);
SELECT count() FROM m WHERE ts < '2026-01-01 00:00:00.010' SETTINGS additional_table_filters = {'m': 'c = \'a\''};
SELECT count() FROM m;
SELECT count() FROM m WHERE toString(ts) = '2026-01-01 00:00:00.000' SETTINGS enable_analyzer = 0;

DROP TABLE m_alias;
DROP TABLE m;
DROP TABLE dist_alias;
DROP TABLE dist_ms;
DROP TABLE dist_ns;
DROP TABLE t_alias;
DROP TABLE t_ms;
DROP TABLE t_ns;
