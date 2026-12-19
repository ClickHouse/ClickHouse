-- Tags: distributed, no-replicated-database
-- Tag no-replicated-database: ON CLUSTER is not allowed

-- A new `CREATE TABLE ... AS merge(...)` is stored as a table of the `Merge` engine, with the arguments evaluated once.

SET distributed_ddl_output_mode = 'none';

CREATE TABLE src_1 (x UInt8) ENGINE = Memory;
CREATE TABLE src_2 (x UInt8) ENGINE = Memory;
INSERT INTO src_1 VALUES (1);
INSERT INTO src_2 VALUES (2);

CREATE TABLE t_two AS merge(currentDatabase(), '^src' || '_');
CREATE TABLE t_one AS merge('^src_');
CREATE TABLE t_re AS merge(REGEXP({CLICKHOUSE_DATABASE:String}), '^src_');
CREATE TABLE t_cols (x UInt8, y String) AS merge(currentDatabase(), '^src_');
CREATE TABLE t_empty EMPTY AS merge(currentDatabase(), '^src_');
CREATE TABLE t_comment AS merge(currentDatabase(), '^src_') COMMENT 'c';

CREATE OR REPLACE TABLE t_two AS merge(currentDatabase(), '^src_1$');

CREATE TABLE t_cluster ON CLUSTER test_shard_localhost AS merge(currentDatabase(), '^src_');

-- The `Merge` engine supports no column `TTL`, so the inferred structure has none, and an explicit one is refused.
CREATE TABLE ttl_src (d Date, x UInt8 TTL d + INTERVAL 1 DAY) ENGINE = MergeTree ORDER BY d;
CREATE TABLE t_ttl AS merge(currentDatabase(), '^ttl_src$');
CREATE TABLE t_ttl_bad (d Date, x UInt8 TTL d + INTERVAL 1 DAY) AS merge(currentDatabase(), '^ttl_src$'); -- { serverError BAD_ARGUMENTS }
DESCRIBE merge(currentDatabase(), '^ttl_src$');

-- The `Merge` engine supports no codecs of subcolumns either.
SET enable_subcolumn_codecs = 1;
CREATE TABLE codec_src (p Tuple(a UInt8), CODEC p.a (ZSTD)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_codec AS merge(currentDatabase(), '^codec_src$');

SELECT name, engine, replaceAll(create_table_query, currentDatabase(), 'db'), comment
FROM system.tables WHERE database = currentDatabase() AND name LIKE 't\_%' ORDER BY name;

SELECT 't_two', count() FROM t_two;
SELECT 't_one', count() FROM t_one;
SELECT 't_re', count() FROM t_re;
SELECT 't_cols', count() FROM t_cols;
SELECT 't_empty', count() FROM t_empty;
SELECT 't_comment', count() FROM t_comment;
SELECT 't_cluster', count() FROM t_cluster;
SELECT 't_ttl', count() FROM t_ttl;
SELECT 't_codec', count() FROM t_codec;

-- A `Merge` table reports the rows of its source tables, so `DROP TABLE ... IF EMPTY` refuses it.
CREATE TABLE m_nonempty AS merge(currentDatabase(), '^src_');
DROP TABLE IF EMPTY m_nonempty SETTINGS ignore_drop_queries_probability = 0; -- { serverError TABLE_NOT_EMPTY }
CREATE TABLE empty_src (x UInt8) ENGINE = Memory;
CREATE TABLE m_empty AS merge(currentDatabase(), '^empty_src$');
DROP TABLE IF EMPTY m_empty SETTINGS ignore_drop_queries_probability = 0;
SELECT 'm', groupArray(name) FROM system.tables WHERE database = currentDatabase() AND name LIKE 'm\_%';

DETACH TABLE t_two;
ATTACH TABLE t_two;
DETACH TABLE t_one;
ATTACH TABLE t_one;
DETACH TABLE t_re;
ATTACH TABLE t_re;

SELECT 't_two', count() FROM t_two;
SELECT 't_one', count() FROM t_one;
SELECT 't_re', count() FROM t_re;
