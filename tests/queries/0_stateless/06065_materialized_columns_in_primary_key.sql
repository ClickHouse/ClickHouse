-- Tags: no-parallel-replicas
-- no-parallel-replicas: EXPLAIN indexes = 1 shows no index analysis with `parallel_replicas_local_plan = 0`.

SET optimize_use_materialized_columns_in_primary_key = 1;

DROP TABLE IF EXISTS t_mat_pk;
CREATE TABLE t_mat_pk (uid UInt8, name String, name_len UInt64 MATERIALIZED length(name)) ENGINE = MergeTree ORDER BY (name_len, name) SETTINGS index_granularity = 1;
INSERT INTO t_mat_pk (uid, name) VALUES (1, 'John');
INSERT INTO t_mat_pk (uid, name) VALUES (2, 'Ksenia');
INSERT INTO t_mat_pk (uid, name) VALUES (3, 'Alice');

SELECT extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT name FROM t_mat_pk WHERE length(name) < 5) WHERE explain LIKE '%Condition:%';
SELECT name FROM t_mat_pk WHERE length(name) < 5;
SELECT extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT uid FROM t_mat_pk WHERE name = 'Alice') WHERE explain LIKE '%Condition:%';
SELECT uid FROM t_mat_pk WHERE name = 'Alice';
SELECT uid FROM t_mat_pk WHERE NOT (length(name) < 5) ORDER BY uid;
-- A condition on the column itself uses the original key.
SELECT extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT uid FROM t_mat_pk WHERE name_len = 6) WHERE explain LIKE '%Condition:%';
SELECT uid FROM t_mat_pk WHERE name_len = 6;

-- The stored value is not the expression's value when the types differ (UInt8 wraps around): not used.
DROP TABLE IF EXISTS t_mat_pk_narrow;
CREATE TABLE t_mat_pk_narrow (name String, name_len UInt8 MATERIALIZED length(name)) ENGINE = MergeTree ORDER BY name_len;
INSERT INTO t_mat_pk_narrow (name) VALUES ('John');
SELECT extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT name FROM t_mat_pk_narrow WHERE length(name) < 5) WHERE explain LIKE '%Condition:%';

-- The same for a `Bool` column computed from a `UInt8`: the stored value of 2 is 1.
DROP TABLE IF EXISTS t_mat_pk_bool;
CREATE TABLE t_mat_pk_bool (a UInt8, x Bool MATERIALIZED a, k UInt64) ENGINE = MergeTree ORDER BY (x, k) SETTINGS index_granularity = 1;
INSERT INTO t_mat_pk_bool (a, k) VALUES (2, 1), (0, 2);
SELECT k FROM t_mat_pk_bool WHERE a = 2;

-- A non-deterministic expression (dictGet) is not replaced, and the read does not touch the dictionary.
DROP TABLE IF EXISTS t_mat_pk_dict_get;
DROP DICTIONARY IF EXISTS t_mat_pk_dict;
DROP TABLE IF EXISTS t_mat_pk_dict_src;
CREATE TABLE t_mat_pk_dict_src (id UInt64, v String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_mat_pk_dict_src VALUES (1, 'a'), (2, 'b');
CREATE DICTIONARY t_mat_pk_dict (id UInt64, v String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 't_mat_pk_dict_src')) LIFETIME(0) LAYOUT(FLAT());
CREATE TABLE t_mat_pk_dict_get (id UInt64, name String, v String MATERIALIZED dictGet('t_mat_pk_dict', 'v', id), name_len UInt64 MATERIALIZED length(name)) ENGINE = MergeTree ORDER BY (name_len, v) SETTINGS index_granularity = 1;
INSERT INTO t_mat_pk_dict_get (id, name) VALUES (1, 'John'), (2, 'Ksenia');
SET check_table_dependencies = 0;
DROP DICTIONARY t_mat_pk_dict;
SELECT extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT name FROM t_mat_pk_dict_get WHERE length(name) < 5) WHERE explain LIKE '%Condition:%';
SELECT name FROM t_mat_pk_dict_get WHERE length(name) < 5;

-- A range on the source column, through the monotonic expression.
DROP TABLE IF EXISTS t_mat_pk_date;
CREATE TABLE t_mat_pk_date (ts DateTime('UTC'), d Date MATERIALIZED toDate(ts), uid UInt64) ENGINE = MergeTree ORDER BY (d, uid) SETTINGS index_granularity = 1;
INSERT INTO t_mat_pk_date SELECT toDateTime('2024-01-01 00:00:00', 'UTC') + number * 3600 * 7, number FROM numbers(100);
SELECT extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT count() FROM t_mat_pk_date WHERE ts >= '2024-01-05 00:00:00' AND ts < '2024-01-06 00:00:00') WHERE explain LIKE '%Condition:%';
SELECT count(), sum(uid) FROM t_mat_pk_date WHERE ts >= '2024-01-05 00:00:00' AND ts < '2024-01-06 00:00:00';

-- Merges of SummingMergeTree change `x`, but not the key column computed from it: not used.
DROP TABLE IF EXISTS t_mat_pk_sum;
CREATE TABLE t_mat_pk_sum (k UInt64, x UInt64, m UInt64 MATERIALIZED intDiv(x, 10)) ENGINE = SummingMergeTree ORDER BY (m, k) SETTINGS index_granularity = 1;
INSERT INTO t_mat_pk_sum (k, x) VALUES (1, 6);
INSERT INTO t_mat_pk_sum (k, x) VALUES (1, 7);
INSERT INTO t_mat_pk_sum (k, x) VALUES (2, 25);
INSERT INTO t_mat_pk_sum (k, x) VALUES (3, 5);
OPTIMIZE TABLE t_mat_pk_sum FINAL;
SELECT count() FROM t_mat_pk_sum WHERE x >= 10;

-- The same for TTL GROUP BY.
DROP TABLE IF EXISTS t_mat_pk_ttl_group_by;
CREATE TABLE t_mat_pk_ttl_group_by (k UInt64, x UInt64, m UInt64 MATERIALIZED intDiv(x, 10), d DateTime) ENGINE = MergeTree ORDER BY (k, m, d) TTL d + INTERVAL 1 DAY GROUP BY k SET x = sum(x) SETTINGS index_granularity = 1;
INSERT INTO t_mat_pk_ttl_group_by (k, x, d) VALUES (1, 6, '2000-01-01 00:00:00'), (1, 7, '2000-01-01 00:00:00'), (1, 5, '2100-01-01 00:00:00'), (2, 25, '2000-01-01 00:00:00');
OPTIMIZE TABLE t_mat_pk_ttl_group_by FINAL;
SELECT count() FROM t_mat_pk_ttl_group_by WHERE x >= 10;

-- A column TTL resets `x`, but does not recompute a key column reading it, directly or through another MATERIALIZED column: not used.
DROP TABLE IF EXISTS t_mat_pk_column_ttl;
CREATE TABLE t_mat_pk_column_ttl (k UInt64, d DateTime, x UInt64 TTL d + INTERVAL 1 DAY, m UInt64 MATERIALIZED intDiv(x, 10)) ENGINE = MergeTree ORDER BY (m, k) SETTINGS index_granularity = 1;
INSERT INTO t_mat_pk_column_ttl (k, d, x) VALUES (1, '2000-01-01 00:00:00', 25), (2, '2100-01-01 00:00:00', 25);
OPTIMIZE TABLE t_mat_pk_column_ttl FINAL;
SELECT count() FROM t_mat_pk_column_ttl WHERE x < 10;

DROP TABLE IF EXISTS t_mat_pk_column_ttl_chain;
CREATE TABLE t_mat_pk_column_ttl_chain (k UInt64, d DateTime, x UInt64 TTL d + INTERVAL 1 DAY, m1 UInt64 MATERIALIZED x, m2 UInt64 MATERIALIZED intDiv(m1, 10)) ENGINE = MergeTree ORDER BY (m2, k) SETTINGS index_granularity = 1;
INSERT INTO t_mat_pk_column_ttl_chain (k, d, x) VALUES (1, '2000-01-01 00:00:00', 25), (2, '2100-01-01 00:00:00', 25);
OPTIMIZE TABLE t_mat_pk_column_ttl_chain FINAL;
SELECT count() FROM t_mat_pk_column_ttl_chain WHERE m1 < 10;

-- SAMPLE adds its range by the name of the sampling column, so the sampling column is not replaced.
DROP TABLE IF EXISTS t_mat_pk_sample;
CREATE TABLE t_mat_pk_sample (uid UInt64, v UInt64, h UInt32 MATERIALIZED intHash32(uid)) ENGINE = MergeTree ORDER BY h SAMPLE BY h SETTINGS index_granularity = 1;
INSERT INTO t_mat_pk_sample (uid, v) SELECT number, number FROM numbers(100);
SELECT extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT count() FROM t_mat_pk_sample SAMPLE 1/2 WHERE v > 0) WHERE explain LIKE '%Condition:%';

-- The query condition cache does not serve the exclusions of the replaced key to a query without the setting.
DROP TABLE IF EXISTS t_mat_pk_qcc;
CREATE TABLE t_mat_pk_qcc (name String, name_len UInt64 MATERIALIZED length(name)) ENGINE = MergeTree ORDER BY (name_len, name) SETTINGS index_granularity = 1;
INSERT INTO t_mat_pk_qcc (name) VALUES ('John'), ('Alice');
INSERT INTO t_mat_pk_qcc (name, name_len) SETTINGS insert_allow_materialized_columns = 1 VALUES ('Ksenia', 100);
SELECT count() FROM t_mat_pk_qcc WHERE name = 'Ksenia' FORMAT Null SETTINGS use_query_condition_cache = 1, optimize_use_materialized_columns_in_primary_key = 1;
SELECT count() FROM t_mat_pk_qcc WHERE name = 'Ksenia' SETTINGS use_query_condition_cache = 1, optimize_use_materialized_columns_in_primary_key = 0;

-- A key column whose expression has another type is not replaced, and does not stop the others from being replaced.
DROP TABLE IF EXISTS t_mat_pk_dynamic;
CREATE TABLE t_mat_pk_dynamic (name String, v Dynamic, name_len UInt64 MATERIALIZED length(name), m UInt64 MATERIALIZED v) ENGINE = MergeTree ORDER BY (name_len, m) SETTINGS index_granularity = 1;
INSERT INTO t_mat_pk_dynamic (name, v) VALUES ('John', 1), ('Ksenia', 2);
SELECT extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT name FROM t_mat_pk_dynamic WHERE length(name) < 5) WHERE explain LIKE '%Condition:%';
SELECT name FROM t_mat_pk_dynamic WHERE length(name) < 5;

-- A key column whose expression reads a column that is not stored is not replaced, and the read does not fail.
DROP TABLE IF EXISTS t_mat_pk_ephemeral;
CREATE TABLE t_mat_pk_ephemeral (raw String EPHEMERAL, h UInt64 MATERIALIZED cityHash64(raw), name String, name_len UInt64 MATERIALIZED length(name)) ENGINE = MergeTree ORDER BY (name_len, h) SETTINGS index_granularity = 1;
INSERT INTO t_mat_pk_ephemeral (raw, name) VALUES ('a', 'John'), ('b', 'Ksenia');
SELECT extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT name FROM t_mat_pk_ephemeral WHERE length(name) < 5) WHERE explain LIKE '%Condition:%';
SELECT name FROM t_mat_pk_ephemeral WHERE length(name) < 5;

-- A projection with the MATERIALIZED column but without its source.
DROP TABLE IF EXISTS t_mat_pk_projection;
CREATE TABLE t_mat_pk_projection (x String, m UInt64 MATERIALIZED length(x), PROJECTION p (SELECT m ORDER BY m)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_mat_pk_projection (x) VALUES ('a'), ('bb');
SELECT m FROM t_mat_pk_projection WHERE m = 2 SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

-- A projection has no TTL of its own, but merges rebuild it from parts that the table's TTL changed.
DROP TABLE IF EXISTS t_mat_pk_projection_column_ttl;
CREATE TABLE t_mat_pk_projection_column_ttl (k UInt64, d DateTime, x UInt64 TTL d + INTERVAL 1 DAY, m UInt64 MATERIALIZED intDiv(x, 10), PROJECTION p (SELECT k, x, m ORDER BY m)) ENGINE = MergeTree ORDER BY (m, k) SETTINGS index_granularity = 1;
INSERT INTO t_mat_pk_projection_column_ttl (k, d, x) VALUES (1, '2000-01-01 00:00:00', 25);
INSERT INTO t_mat_pk_projection_column_ttl (k, d, x) VALUES (2, '2000-01-01 00:00:00', 35);
OPTIMIZE TABLE t_mat_pk_projection_column_ttl FINAL;
SELECT count() FROM t_mat_pk_projection_column_ttl WHERE x < 10 SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE IF EXISTS t_mat_pk_projection_ttl_group_by;
CREATE TABLE t_mat_pk_projection_ttl_group_by (k UInt64, x UInt64, m UInt64 MATERIALIZED intDiv(x, 10), d DateTime, PROJECTION p (SELECT k, x, m, d ORDER BY (m, d))) ENGINE = MergeTree ORDER BY (k, m, d) TTL d + INTERVAL 1 DAY GROUP BY k SET x = sum(x) SETTINGS index_granularity = 1;
INSERT INTO t_mat_pk_projection_ttl_group_by (k, x, d) VALUES (1, 6, '2000-01-01 00:00:00'), (1, 7, '2000-01-01 00:00:00'), (1, 5, '2100-01-01 00:00:00'), (2, 25, '2000-01-01 00:00:00');
OPTIMIZE TABLE t_mat_pk_projection_ttl_group_by FINAL;
SELECT count() FROM t_mat_pk_projection_ttl_group_by WHERE x >= 10 SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

-- The projection has the MATERIALIZED columns of the chain, but not the TTL column they read. The TTL keeps the key column `m2` stale.
DROP TABLE IF EXISTS t_mat_pk_projection_ttl_chain;
CREATE TABLE t_mat_pk_projection_ttl_chain (k UInt64, d DateTime, x UInt64 TTL d + INTERVAL 1 DAY, m1 UInt64 MATERIALIZED intDiv(x, 10), m2 UInt64 MATERIALIZED m1 * 2, PROJECTION p (SELECT k, m1, m2 ORDER BY m2)) ENGINE = MergeTree ORDER BY (m2, k) SETTINGS index_granularity = 1;
INSERT INTO t_mat_pk_projection_ttl_chain (k, d, x) VALUES (1, '2000-01-01 00:00:00', 25);
INSERT INTO t_mat_pk_projection_ttl_chain (k, d, x) VALUES (2, '2100-01-01 00:00:00', 35);
OPTIMIZE TABLE t_mat_pk_projection_ttl_chain FINAL;
SELECT k FROM t_mat_pk_projection_ttl_chain WHERE m1 = 0 SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

-- A function gated by a setting is made with the setting on, as when a read fills a column from its default.
DROP TABLE IF EXISTS t_mat_pk_gated;
SET allow_deprecated_error_prone_window_functions = 1;
CREATE TABLE t_mat_pk_gated (x Int64, d Int64 MATERIALIZED runningDifference(x), name String, name_len UInt64 MATERIALIZED length(name)) ENGINE = MergeTree ORDER BY (name_len, d) SETTINGS index_granularity = 1;
INSERT INTO t_mat_pk_gated (x, name) VALUES (1, 'John'), (2, 'Ksenia');
SET allow_deprecated_error_prone_window_functions = 0;
SELECT extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT name FROM t_mat_pk_gated WHERE length(name) < 5) WHERE explain LIKE '%Condition:%';
SELECT name FROM t_mat_pk_gated WHERE length(name) < 5;

-- A lambda parameter is not a column.
DROP TABLE IF EXISTS t_mat_pk_lambda;
CREATE TABLE t_mat_pk_lambda (arr Array(UInt64), m Array(UInt64) MATERIALIZED arrayMap(x -> x + 1, arr)) ENGINE = MergeTree ORDER BY m SETTINGS index_granularity = 1;
INSERT INTO t_mat_pk_lambda (arr) VALUES ([1]), ([5]);
SELECT extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT arr FROM t_mat_pk_lambda WHERE arrayMap(x -> x + 1, arr) = [2]) WHERE explain LIKE '%Condition:%';
SELECT arr FROM t_mat_pk_lambda WHERE arrayMap(x -> x + 1, arr) = [2];

-- A function that the query may not call is made with the table's context, as when a read fills a column from its default.
DROP TABLE IF EXISTS t_mat_pk_ai;
CREATE TABLE t_mat_pk_ai (name String, label String MATERIALIZED aiClassify(name, ['a', 'b']), name_len UInt64 MATERIALIZED length(name)) ENGINE = MergeTree ORDER BY (name_len, label) SETTINGS index_granularity = 1;
INSERT INTO t_mat_pk_ai (name, label, name_len) SETTINGS insert_allow_materialized_columns = 1 VALUES ('John', 'a', 4), ('Ksenia', 'b', 6);
SELECT extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT name FROM t_mat_pk_ai WHERE length(name) < 5 SETTINGS allow_ai_functions = 0) WHERE explain LIKE '%Condition:%';
SELECT name FROM t_mat_pk_ai WHERE length(name) < 5 SETTINGS allow_ai_functions = 0;

DROP TABLE IF EXISTS t_mat_pk_demangle;
SET allow_introspection_functions = 1;
CREATE TABLE t_mat_pk_demangle (sym String, fn String MATERIALIZED demangle(sym), name String, name_len UInt64 MATERIALIZED length(name)) ENGINE = MergeTree ORDER BY (name_len, fn) SETTINGS index_granularity = 1;
INSERT INTO t_mat_pk_demangle (sym, name) VALUES ('_Z1fv', 'John'), ('_Z1gv', 'Ksenia');
SET allow_introspection_functions = 0;
SELECT extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT name FROM t_mat_pk_demangle WHERE length(name) < 5) WHERE explain LIKE '%Condition:%';
SELECT name FROM t_mat_pk_demangle WHERE length(name) < 5;

-- A key column whose expression reads no column is not replaced, so its functions, disabled by default, are not made.
DROP TABLE IF EXISTS t_mat_pk_no_source;
SET allow_get_client_http_header = 1;
CREATE TABLE t_mat_pk_no_source (h String MATERIALIZED getClientHTTPHeader('X'), name String, name_len UInt64 MATERIALIZED length(name)) ENGINE = MergeTree ORDER BY (name_len, h) SETTINGS index_granularity = 1;
INSERT INTO t_mat_pk_no_source (name) VALUES ('John'), ('Ksenia');
SET allow_get_client_http_header = 0;
SELECT extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT name FROM t_mat_pk_no_source WHERE length(name) < 5) WHERE explain LIKE '%Condition:%';
SELECT name FROM t_mat_pk_no_source WHERE length(name) < 5;

-- Distributed index analysis sends the condition on the source column to the replicas.
DROP TABLE IF EXISTS t_mat_pk_dia;
CREATE TABLE t_mat_pk_dia (ts DateTime('UTC'), m DateTime('UTC') MATERIALIZED toStartOfMinute(ts), v UInt64) ENGINE = MergeTree ORDER BY m SETTINGS index_granularity = 1, distributed_index_analysis_min_parts_to_activate = 0, distributed_index_analysis_min_indexes_bytes_to_activate = 0, auto_statistics_types = '';
SYSTEM STOP MERGES t_mat_pk_dia;
INSERT INTO t_mat_pk_dia (ts, v) SELECT toDateTime('2024-01-01 00:00:00', 'UTC') + number * 60, number FROM numbers(20) SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, max_insert_threads = 1;
-- Ignore `Cannot connect to {}. It will not participate in distributed index analysis`.
SET send_logs_level = 'error';
SELECT
    (SELECT groupArray(trimBoth(explain)) FROM (EXPLAIN indexes = 1 SELECT * FROM t_mat_pk_dia WHERE ts = toDateTime('2024-01-01 00:05:00', 'UTC') SETTINGS distributed_index_analysis = 0) WHERE match(explain, '(Parts|Granules): \\d+/\\d+'))
    = (SELECT groupArray(trimBoth(explain)) FROM (EXPLAIN indexes = 1 SELECT * FROM t_mat_pk_dia WHERE ts = toDateTime('2024-01-01 00:05:00', 'UTC') SETTINGS distributed_index_analysis = 1, cluster_for_parallel_replicas = 'parallel_replicas', max_parallel_replicas = 11) WHERE match(explain, '(Parts|Granules): \\d+/\\d+'));
-- The equality above holds trivially if distributed index analysis did not run; the replicas analyzed their parts without a fallback.
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['DistributedIndexAnalysisMicroseconds'] > 0, ProfileEvents['DistributedIndexAnalysisReplicaFallback'], ProfileEvents['DistributedIndexAnalysisMissingParts']
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND event_time >= now() - 600 AND type = 'QueryFinish' AND is_initial_query
    AND query_kind = 'Select' AND position(query, 'distributed_index_analysis = 1') > 0 AND has(databases, currentDatabase())
ORDER BY event_time_microseconds DESC
LIMIT 1;

DROP TABLE t_mat_pk;
DROP TABLE t_mat_pk_narrow;
DROP TABLE t_mat_pk_bool;
DROP TABLE t_mat_pk_date;
DROP TABLE t_mat_pk_sum;
DROP TABLE t_mat_pk_ttl_group_by;
DROP TABLE t_mat_pk_column_ttl;
DROP TABLE t_mat_pk_column_ttl_chain;
DROP TABLE t_mat_pk_sample;
DROP TABLE t_mat_pk_qcc;
DROP TABLE t_mat_pk_dynamic;
DROP TABLE t_mat_pk_dict_get;
DROP TABLE t_mat_pk_dict_src;
DROP TABLE t_mat_pk_ephemeral;
DROP TABLE t_mat_pk_projection;
DROP TABLE t_mat_pk_projection_column_ttl;
DROP TABLE t_mat_pk_projection_ttl_group_by;
DROP TABLE t_mat_pk_projection_ttl_chain;
DROP TABLE t_mat_pk_gated;
DROP TABLE t_mat_pk_lambda;
DROP TABLE t_mat_pk_ai;
DROP TABLE t_mat_pk_demangle;
DROP TABLE t_mat_pk_no_source;
DROP TABLE t_mat_pk_dia;
