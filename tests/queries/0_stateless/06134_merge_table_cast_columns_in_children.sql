-- Tags: shard

-- A `Merge` table over `Distributed` children whose time column converts from `DateTime64(9)` to the declared
-- `DateTime64(3)` without preserving the order: distinct values can collapse. By default the children only
-- return their columns, and the initiator evaluates the query. With `merge_table_cast_columns_in_children`
-- the children evaluate it, reading the column as `_CAST(ts, 'DateTime64(3, \'UTC\')')`, so every answer
-- must be the same as without the setting, including over values with digits below the millisecond. Other
-- differences between the children and the `Merge` table are in 06171_merge_table_cast_columns_in_children_other_columns.

-- Four values per millisecond in `t_ns`, so the conversion collapses them.
CREATE TABLE t_ns (ts DateTime64(9, 'UTC'), n UInt64, c String) ENGINE = MergeTree ORDER BY (ts, c);
CREATE TABLE t_ms (ts DateTime64(3, 'UTC'), n UInt64, c String) ENGINE = MergeTree ORDER BY (ts, c);
INSERT INTO t_ns SELECT toDateTime64('2026-01-01 00:00:00', 9, 'UTC') + toIntervalNanosecond(number * 250000), number, if(number % 2, 'a', 'b') FROM numbers(1000);
INSERT INTO t_ms SELECT toDateTime64('2026-02-01 00:00:00', 3, 'UTC') + toIntervalMillisecond(number), number + 1000, if(number % 2, 'a', 'b') FROM numbers(1000);
CREATE TABLE dist_ns AS t_ns ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_ns);
CREATE TABLE dist_ms AS t_ms ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_ms);
CREATE TABLE m (ts DateTime64(3, 'UTC'), n UInt64, c String) ENGINE = Merge(currentDatabase(), '^dist_(ns|ms)$');

-- Drifted subcolumns, read on their own or through functions the analyzer turns into subcolumns, behind a
-- `Distributed` child and in a local child.
CREATE TABLE t_sub (id UInt64, s Tuple(ts DateTime64(9, 'UTC'), k String), mm Map(String, DateTime64(9, 'UTC')), x Nullable(DateTime64(9, 'UTC')))
    ENGINE = MergeTree ORDER BY id;
INSERT INTO t_sub SELECT number, (toDateTime64('2026-01-01 00:00:00', 9, 'UTC') + toIntervalNanosecond(number * 250000), toString(number % 3)),
    map('k', toDateTime64('2026-01-01 00:00:00', 9, 'UTC') + toIntervalNanosecond(number * 250000)),
    if(number % 5 = 0, NULL, toDateTime64('2026-01-01 00:00:00', 9, 'UTC') + toIntervalNanosecond(number * 250000)) FROM numbers(100);
CREATE TABLE t_sub_local AS t_sub;
INSERT INTO t_sub_local SELECT * FROM t_sub;
CREATE TABLE dist_sub AS t_sub ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_sub);
CREATE TABLE m_sub (id UInt64, s Tuple(ts DateTime64(3, 'UTC'), k String), mm Map(String, DateTime64(3, 'UTC')), x Nullable(DateTime64(3, 'UTC')))
    ENGINE = Merge(currentDatabase(), '^(dist_sub|t_sub_local)$');

-- Granules of 100 rows, to check which ones the shards read.
CREATE TABLE t_pk (ts DateTime64(9, 'UTC')) ENGINE = MergeTree ORDER BY ts SETTINGS index_granularity = 100;
INSERT INTO t_pk SELECT toDateTime64('2026-01-01 00:00:00', 9, 'UTC') + toIntervalMillisecond(number) FROM numbers(10000);
CREATE TABLE dist_pk AS t_pk ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_pk);
CREATE TABLE m_pk (ts DateTime64(3, 'UTC')) ENGINE = Merge(currentDatabase(), '^dist_pk$');

SELECT '-- default: the children only return their columns';
SET merge_table_cast_columns_in_children = 0;
SELECT 'children process the query';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT ts FROM m ORDER BY ts DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT s.ts FROM m_sub ORDER BY s.ts DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT ts FROM m ORDER BY ts DESC LIMIT 2 SETTINGS additional_table_filters = {'m': 'c = \'a\''}) WHERE explain ILIKE '%Merge sorted streams%';
SELECT 'a cast in the query keeps the default';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT _CAST(x, 'Nullable(DateTime64(3, \'UTC\'))') FROM m_sub ORDER BY _CAST(x, 'Nullable(DateTime64(3, \'UTC\'))') DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT _CAST(n, 'UInt64') FROM m ORDER BY _CAST(n, 'UInt64') DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT 'so does a filter of additional_table_filters for a Merge table with a local child';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT id FROM m_sub ORDER BY id DESC LIMIT 2 SETTINGS additional_table_filters = {'m_sub': 'id < 5'}) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() FROM m WHERE toString(ts) = '2026-01-01 00:00:00.000';
SELECT count() FROM m WHERE ts = '2026-01-01 00:00:00.000';
SELECT toString(ts), toTypeName(ts) FROM m ORDER BY ts, n LIMIT 3;
SELECT toString(ts) AS s, count() FROM m WHERE ts < '2026-01-01 00:00:00.002' GROUP BY s ORDER BY s;
SELECT DISTINCT ts FROM m ORDER BY ts LIMIT 3;
SELECT uniqExact(ts), min(ts), max(ts) FROM m;
SELECT ts, n FROM m ORDER BY ts, n LIMIT 1 BY ts LIMIT 3;
SELECT ts, n FROM m ORDER BY ts DESC, n DESC LIMIT 3;
SELECT max(cnt) FROM (SELECT count() OVER (PARTITION BY ts) AS cnt FROM m);
SELECT ts, c FROM m ORDER BY ts, c LIMIT 10;
SELECT ts, c FROM m WHERE ts < '2026-01-01 00:00:00.002' ORDER BY ts DESC, c DESC LIMIT 10;
SELECT DISTINCT ts, c FROM m ORDER BY ts, c LIMIT 4;
SELECT ts, c FROM m ORDER BY ts, c LIMIT 1 BY ts, c LIMIT 4;
SELECT ts, c, count() FROM m WHERE ts < '2026-01-01 00:00:00.002' GROUP BY ts, c ORDER BY ts, c SETTINGS optimize_aggregation_in_order = 1;
SELECT count() FROM m WHERE ts < '2026-01-01 00:00:00.010' SETTINGS additional_table_filters = {'m': 'c = \'a\''};
SELECT count() FROM m;
SELECT count() FROM m WHERE toString(ts) = '2026-01-01 00:00:00.000' SETTINGS enable_analyzer = 0;
SELECT count() FROM m_sub WHERE toString(s.ts) = '2026-01-01 00:00:00.000';
SELECT toString(s.ts) AS v, count() FROM m_sub GROUP BY v ORDER BY v LIMIT 3;
SELECT toString(tupleElement(s, 'ts')), s.k FROM m_sub ORDER BY s.ts DESC, id DESC LIMIT 3;
SELECT DISTINCT s.ts FROM m_sub ORDER BY s.ts LIMIT 3;
SELECT toString(mapValues(mm)[1]) AS v, count() FROM m_sub GROUP BY v ORDER BY v LIMIT 3;
SELECT countIf(isNull(x)), countIf(toString(x) = '2026-01-01 00:00:00.001') FROM m_sub;
SELECT id, toString(x), toString(_CAST(x, 'Nullable(DateTime64(3, \'UTC\'))')) FROM m_sub WHERE id IN (1, 6) ORDER BY id;
SELECT id, toString(s.ts), toString(_CAST(s.ts, 'DateTime64(3, \'UTC\')')) FROM m_sub WHERE id IN (1, 6) ORDER BY id;
SELECT id, toString(mm.key_k), toString(_CAST(mm.key_k, 'DateTime64(3, \'UTC\')')) FROM m_sub WHERE id IN (1, 6) ORDER BY id;
SELECT n, _CAST(n, 'UInt64') FROM m ORDER BY n LIMIT 2;
SELECT count() FROM m_sub SETTINGS additional_table_filters = {'m_sub': 'id < 5'};

SELECT '-- cast: the children evaluate the query in the `Merge` types, and every answer is the same';
SET merge_table_cast_columns_in_children = 1;
SELECT 'children process the query';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT ts FROM m ORDER BY ts DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT s.ts FROM m_sub ORDER BY s.ts DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT ts FROM m ORDER BY ts DESC LIMIT 2 SETTINGS additional_table_filters = {'m': 'c = \'a\''}) WHERE explain ILIKE '%Merge sorted streams%';
SELECT 'a cast in the query keeps the default';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT _CAST(x, 'Nullable(DateTime64(3, \'UTC\'))') FROM m_sub ORDER BY _CAST(x, 'Nullable(DateTime64(3, \'UTC\'))') DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT _CAST(n, 'UInt64') FROM m ORDER BY _CAST(n, 'UInt64') DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT 'so does a filter of additional_table_filters for a Merge table with a local child';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT id FROM m_sub ORDER BY id DESC LIMIT 2 SETTINGS additional_table_filters = {'m_sub': 'id < 5'}) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() FROM m WHERE toString(ts) = '2026-01-01 00:00:00.000';
SELECT count() FROM m WHERE ts = '2026-01-01 00:00:00.000';
SELECT toString(ts), toTypeName(ts) FROM m ORDER BY ts, n LIMIT 3;
SELECT toString(ts) AS s, count() FROM m WHERE ts < '2026-01-01 00:00:00.002' GROUP BY s ORDER BY s;
SELECT DISTINCT ts FROM m ORDER BY ts LIMIT 3;
SELECT uniqExact(ts), min(ts), max(ts) FROM m;
SELECT ts, n FROM m ORDER BY ts, n LIMIT 1 BY ts LIMIT 3;
SELECT ts, n FROM m ORDER BY ts DESC, n DESC LIMIT 3;
SELECT max(cnt) FROM (SELECT count() OVER (PARTITION BY ts) AS cnt FROM m);
SELECT ts, c FROM m ORDER BY ts, c LIMIT 10;
SELECT ts, c FROM m WHERE ts < '2026-01-01 00:00:00.002' ORDER BY ts DESC, c DESC LIMIT 10;
SELECT DISTINCT ts, c FROM m ORDER BY ts, c LIMIT 4;
SELECT ts, c FROM m ORDER BY ts, c LIMIT 1 BY ts, c LIMIT 4;
SELECT ts, c, count() FROM m WHERE ts < '2026-01-01 00:00:00.002' GROUP BY ts, c ORDER BY ts, c SETTINGS optimize_aggregation_in_order = 1;
SELECT count() FROM m WHERE ts < '2026-01-01 00:00:00.010' SETTINGS additional_table_filters = {'m': 'c = \'a\''};
SELECT count() FROM m;
SELECT count() FROM m WHERE toString(ts) = '2026-01-01 00:00:00.000' SETTINGS enable_analyzer = 0;
SELECT count() FROM m_sub WHERE toString(s.ts) = '2026-01-01 00:00:00.000';
SELECT toString(s.ts) AS v, count() FROM m_sub GROUP BY v ORDER BY v LIMIT 3;
SELECT toString(tupleElement(s, 'ts')), s.k FROM m_sub ORDER BY s.ts DESC, id DESC LIMIT 3;
SELECT DISTINCT s.ts FROM m_sub ORDER BY s.ts LIMIT 3;
SELECT toString(mapValues(mm)[1]) AS v, count() FROM m_sub GROUP BY v ORDER BY v LIMIT 3;
SELECT countIf(isNull(x)), countIf(toString(x) = '2026-01-01 00:00:00.001') FROM m_sub;
SELECT id, toString(x), toString(_CAST(x, 'Nullable(DateTime64(3, \'UTC\'))')) FROM m_sub WHERE id IN (1, 6) ORDER BY id;
SELECT id, toString(s.ts), toString(_CAST(s.ts, 'DateTime64(3, \'UTC\')')) FROM m_sub WHERE id IN (1, 6) ORDER BY id;
SELECT id, toString(mm.key_k), toString(_CAST(mm.key_k, 'DateTime64(3, \'UTC\')')) FROM m_sub WHERE id IN (1, 6) ORDER BY id;
SELECT n, _CAST(n, 'UInt64') FROM m ORDER BY n LIMIT 2;
SELECT count() FROM m_sub SETTINGS additional_table_filters = {'m_sub': 'id < 5'};

SELECT '-- with the setting, the shards use the primary key through the cast, and read only the granules that can match';
SELECT count() FROM m_pk WHERE ts < '2026-01-01 00:00:00.010' SETTINGS prefer_localhost_replica = 0, max_rows_to_read = 1000, merge_table_cast_columns_in_children = 0; -- { serverError TOO_MANY_ROWS }
SELECT count() FROM m_pk WHERE ts < '2026-01-01 00:00:00.010' SETTINGS prefer_localhost_replica = 0, max_rows_to_read = 1000, merge_table_cast_columns_in_children = 1;
