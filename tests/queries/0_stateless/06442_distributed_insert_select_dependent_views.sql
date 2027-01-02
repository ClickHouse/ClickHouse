-- Tags: distributed, no-random-detach
-- no-random-detach: the background refresh of the refreshable materialized view reads `dist_with_view`, and fails
--   with `UNKNOWN_TABLE` while the table is detached before a query

-- With `parallel_distributed_insert_select = 2` the shards insert into the underlying table. An INSERT SELECT into a
-- `Distributed` table must still push the rows to the materialized views that read from this `Distributed` table.

SET distributed_foreground_insert = 1;

DROP TABLE IF EXISTS rmv, mv_alias, mv_dist, alias_with_view, alias_plain, dist_with_view, dist_plain, dist_src, v, dst, src;

CREATE TABLE src (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO src SELECT number FROM numbers(100);
CREATE TABLE dst (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE v (k UInt64) ENGINE = MergeTree ORDER BY k;

CREATE TABLE dist_src AS src ENGINE = Distributed(test_shard_localhost, currentDatabase(), src);

CREATE TABLE dist_with_view AS dst ENGINE = Distributed(test_shard_localhost, currentDatabase(), dst);
CREATE MATERIALIZED VIEW mv_dist TO v AS SELECT k FROM dist_with_view;
CREATE TABLE alias_plain ENGINE = Alias(currentDatabase(), 'dist_with_view');

CREATE TABLE dist_plain AS dst ENGINE = Distributed(test_shard_localhost, currentDatabase(), dst);
CREATE TABLE alias_with_view ENGINE = Alias(currentDatabase(), 'dist_plain');
CREATE MATERIALIZED VIEW mv_alias TO v AS SELECT k FROM alias_with_view;

INSERT INTO dist_with_view SELECT k FROM dist_src SETTINGS parallel_distributed_insert_select = 0;
SELECT 'Distributed, 0', (SELECT count() FROM dst), (SELECT count() FROM v);
TRUNCATE TABLE dst;
TRUNCATE TABLE v;

INSERT INTO dist_with_view SELECT k FROM dist_src SETTINGS parallel_distributed_insert_select = 1;
SELECT 'Distributed, 1', (SELECT count() FROM dst), (SELECT count() FROM v);
TRUNCATE TABLE dst;
TRUNCATE TABLE v;

INSERT INTO dist_with_view SELECT k FROM dist_src SETTINGS parallel_distributed_insert_select = 2;
SELECT 'Distributed, 2', (SELECT count() FROM dst), (SELECT count() FROM v);
TRUNCATE TABLE dst;
TRUNCATE TABLE v;

-- The view reads from the `Distributed` table, the INSERT names an `Alias` of it.

INSERT INTO alias_plain SELECT k FROM dist_src SETTINGS parallel_distributed_insert_select = 0;
SELECT 'view behind Alias, 0', (SELECT count() FROM dst), (SELECT count() FROM v);
TRUNCATE TABLE dst;
TRUNCATE TABLE v;

INSERT INTO alias_plain SELECT k FROM dist_src SETTINGS parallel_distributed_insert_select = 1;
SELECT 'view behind Alias, 1', (SELECT count() FROM dst), (SELECT count() FROM v);
TRUNCATE TABLE dst;
TRUNCATE TABLE v;

INSERT INTO alias_plain SELECT k FROM dist_src SETTINGS parallel_distributed_insert_select = 2;
SELECT 'view behind Alias, 2', (SELECT count() FROM dst), (SELECT count() FROM v);
TRUNCATE TABLE dst;
TRUNCATE TABLE v;

-- The view reads from the `Alias`, no view reads from the `Distributed` table.

INSERT INTO alias_with_view SELECT k FROM dist_src SETTINGS parallel_distributed_insert_select = 0;
SELECT 'view on Alias, 0', (SELECT count() FROM dst), (SELECT count() FROM v);
TRUNCATE TABLE dst;
TRUNCATE TABLE v;

INSERT INTO alias_with_view SELECT k FROM dist_src SETTINGS parallel_distributed_insert_select = 1;
SELECT 'view on Alias, 1', (SELECT count() FROM dst), (SELECT count() FROM v);
TRUNCATE TABLE dst;
TRUNCATE TABLE v;

INSERT INTO alias_with_view SELECT k FROM dist_src SETTINGS parallel_distributed_insert_select = 2;
SELECT 'view on Alias, 2', (SELECT count() FROM dst), (SELECT count() FROM v);
TRUNCATE TABLE dst;
TRUNCATE TABLE v;

-- The source is a cluster table function.

INSERT INTO FUNCTION file(currentDatabase() || '_06442.tsv', 'TSV', 'k UInt64') SELECT number FROM numbers(100) SETTINGS engine_file_truncate_on_insert = 1;

INSERT INTO dist_with_view SELECT k FROM fileCluster('test_shard_localhost', currentDatabase() || '_06442.tsv', 'TSV', 'k UInt64') SETTINGS parallel_distributed_insert_select = 0;
SELECT 'fileCluster, 0', (SELECT count() FROM dst), (SELECT count() FROM v);
TRUNCATE TABLE dst;
TRUNCATE TABLE v;

INSERT INTO dist_with_view SELECT k FROM fileCluster('test_shard_localhost', currentDatabase() || '_06442.tsv', 'TSV', 'k UInt64') SETTINGS parallel_distributed_insert_select = 1;
SELECT 'fileCluster, 1', (SELECT count() FROM dst), (SELECT count() FROM v);
TRUNCATE TABLE dst;
TRUNCATE TABLE v;

INSERT INTO dist_with_view SELECT k FROM fileCluster('test_shard_localhost', currentDatabase() || '_06442.tsv', 'TSV', 'k UInt64') SETTINGS parallel_distributed_insert_select = 2;
SELECT 'fileCluster, 2', (SELECT count() FROM dst), (SELECT count() FROM v);
TRUNCATE TABLE dst;
TRUNCATE TABLE v;

-- By default the rows for the shards are sent in the background. The view does not wait for them.

SYSTEM STOP DISTRIBUTED SENDS dist_with_view;
INSERT INTO dist_with_view SELECT k FROM dist_src SETTINGS parallel_distributed_insert_select = 2, distributed_foreground_insert = 0, prefer_localhost_replica = 0;
SELECT 'background, 2, queued', (SELECT count() FROM dst), (SELECT count() FROM v);
SYSTEM FLUSH DISTRIBUTED dist_with_view;
SELECT 'background, 2, sent', (SELECT count() FROM dst), (SELECT count() FROM v);
SYSTEM START DISTRIBUTED SENDS dist_with_view;
TRUNCATE TABLE dst;
TRUNCATE TABLE v;

-- The INSERT SELECT is the refresh of a view that appends to the `Distributed` table.

CREATE MATERIALIZED VIEW rmv REFRESH AFTER 1 YEAR SETTINGS all_replicas = 1 APPEND TO dist_with_view EMPTY AS
    SELECT k FROM dist_src SETTINGS parallel_distributed_insert_select = 2, distributed_foreground_insert = 1;
SYSTEM REFRESH VIEW rmv;
SYSTEM WAIT VIEW rmv;
SYSTEM FLUSH DISTRIBUTED dist_with_view;
SELECT 'refresh, 2', (SELECT count() FROM dst), (SELECT count() FROM v);
TRUNCATE TABLE dst;
TRUNCATE TABLE v;

DROP TABLE rmv, mv_alias, mv_dist, alias_with_view, alias_plain, dist_with_view, dist_plain;

-- Without a view the shards still do the INSERT. Only they can write to several shards when there is no sharding key.

CREATE TABLE dist_src_two AS src ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), src);
CREATE TABLE dist_two AS dst ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), dst);
CREATE TABLE alias_two ENGINE = Alias(currentDatabase(), 'dist_two');

INSERT INTO dist_two SELECT k FROM dist_src_two SETTINGS parallel_distributed_insert_select = 2;
INSERT INTO alias_two SELECT k FROM dist_src_two SETTINGS parallel_distributed_insert_select = 2;
SELECT 'no view', count() FROM dst;
TRUNCATE TABLE dst;

CREATE MATERIALIZED VIEW mv_two TO v AS SELECT k FROM dist_two;
INSERT INTO dist_two SELECT k FROM dist_src_two SETTINGS parallel_distributed_insert_select = 2; -- { serverError STORAGE_REQUIRES_PARAMETER }
DROP TABLE mv_two;
INSERT INTO dist_two SELECT k FROM dist_src_two SETTINGS parallel_distributed_insert_select = 2;
SELECT 'view on Distributed dropped', (SELECT count() FROM dst), (SELECT count() FROM v);
TRUNCATE TABLE dst;

CREATE MATERIALIZED VIEW mv_two TO v AS SELECT k FROM alias_two;
INSERT INTO alias_two SELECT k FROM dist_src_two SETTINGS parallel_distributed_insert_select = 2; -- { serverError STORAGE_REQUIRES_PARAMETER }
DROP TABLE mv_two;
INSERT INTO alias_two SELECT k FROM dist_src_two SETTINGS parallel_distributed_insert_select = 2;
SELECT 'view on Alias dropped', (SELECT count() FROM dst), (SELECT count() FROM v);

DROP TABLE alias_two, dist_two, dist_src_two, dist_src, v, dst, src;
