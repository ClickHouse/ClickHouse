-- Tags: shard, need-query-parameters
-- `s = ''` is rewritten to `empty(s)`. Shard pruning must still see that constant.
-- With default weights, shard_num = cityHash64(value) % 2 + 1.
-- cityHash64('') % 2 + 1 = 2 and cityHash64('a') % 2 + 1 = 1 for String,
-- LowCardinality(String) and FixedString(2).
-- Shard 1 (shard_0) holds ids 10 and 11. Shard 2 (shard_1) holds ids 20 and 21.
-- A single value is read from the shard that owns it.
-- `s = '' OR s = 'a'` needs both shards, and each shard still applies the whole OR,
-- so every inserted row is returned.
-- `cityHash64` of a Nullable column is Nullable(UInt64) and is not a legal sharding key.
-- Nullable is covered by `06067_empty_string_read_in_order`.
-- Local tables live in the shared `shard_0` and `shard_1` databases, so the table name
-- is the per-run database name. Parallel reruns then keep separate tables.
-- The distributed tables list their columns. `CREATE TABLE ... AS shard_0.{name:Identifier}`
-- does not parse: the `AS` name parser does not accept a query parameter after the database dot.

SET enable_analyzer = 1;
SET optimize_empty_string_comparisons = 1;
SET optimize_skip_unused_shards = 1;
SET force_optimize_skip_unused_shards = 2;

DROP TABLE IF EXISTS shard_0.{CLICKHOUSE_DATABASE:Identifier};
DROP TABLE IF EXISTS shard_1.{CLICKHOUSE_DATABASE:Identifier};
DROP TABLE IF EXISTS t_128595_str_dist;
DROP TABLE IF EXISTS shard_0.{CLICKHOUSE_DATABASE_1:Identifier};
DROP TABLE IF EXISTS shard_1.{CLICKHOUSE_DATABASE_1:Identifier};
DROP TABLE IF EXISTS t_128595_lc_dist;
DROP TABLE IF EXISTS shard_0.{CLICKHOUSE_DATABASE_2:Identifier};
DROP TABLE IF EXISTS shard_1.{CLICKHOUSE_DATABASE_2:Identifier};
DROP TABLE IF EXISTS t_128595_fs_dist;

CREATE DATABASE IF NOT EXISTS shard_0;
CREATE DATABASE IF NOT EXISTS shard_1;

CREATE TABLE shard_0.{CLICKHOUSE_DATABASE:Identifier} (id UInt8, s String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE shard_1.{CLICKHOUSE_DATABASE:Identifier} (id UInt8, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO shard_0.{CLICKHOUSE_DATABASE:Identifier} VALUES (10, ''), (11, 'a');
INSERT INTO shard_1.{CLICKHOUSE_DATABASE:Identifier} VALUES (20, ''), (21, 'a');
CREATE TABLE t_128595_str_dist (id UInt8, s String) ENGINE = Distributed(test_cluster_two_shards_different_databases, '', {CLICKHOUSE_DATABASE:Identifier}, cityHash64(s));

CREATE TABLE shard_0.{CLICKHOUSE_DATABASE_1:Identifier} (id UInt8, s LowCardinality(String)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE shard_1.{CLICKHOUSE_DATABASE_1:Identifier} (id UInt8, s LowCardinality(String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO shard_0.{CLICKHOUSE_DATABASE_1:Identifier} VALUES (10, ''), (11, 'a');
INSERT INTO shard_1.{CLICKHOUSE_DATABASE_1:Identifier} VALUES (20, ''), (21, 'a');
CREATE TABLE t_128595_lc_dist (id UInt8, s LowCardinality(String)) ENGINE = Distributed(test_cluster_two_shards_different_databases, '', {CLICKHOUSE_DATABASE_1:Identifier}, cityHash64(s));

CREATE TABLE shard_0.{CLICKHOUSE_DATABASE_2:Identifier} (id UInt8, s FixedString(2)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE shard_1.{CLICKHOUSE_DATABASE_2:Identifier} (id UInt8, s FixedString(2)) ENGINE = MergeTree ORDER BY id;
INSERT INTO shard_0.{CLICKHOUSE_DATABASE_2:Identifier} VALUES (10, ''), (11, 'a');
INSERT INTO shard_1.{CLICKHOUSE_DATABASE_2:Identifier} VALUES (20, ''), (21, 'a');
CREATE TABLE t_128595_fs_dist (id UInt8, s FixedString(2)) ENGINE = Distributed(test_cluster_two_shards_different_databases, '', {CLICKHOUSE_DATABASE_2:Identifier}, cityHash64(s));

SELECT 'string =';
SELECT id FROM t_128595_str_dist WHERE s = '' ORDER BY id;
SELECT 'string empty()';
SELECT id FROM t_128595_str_dist WHERE empty(s) ORDER BY id;
SELECT 'string reversed';
SELECT id FROM t_128595_str_dist WHERE '' = s ORDER BY id;
SELECT 'string a';
SELECT id FROM t_128595_str_dist WHERE s = 'a' ORDER BY id;
SELECT 'string or';
SELECT id FROM t_128595_str_dist WHERE s = '' OR s = 'a' ORDER BY id;

SELECT 'lc =';
SELECT id FROM t_128595_lc_dist WHERE s = '' ORDER BY id;
SELECT 'lc empty()';
SELECT id FROM t_128595_lc_dist WHERE empty(s) ORDER BY id;
SELECT 'lc reversed';
SELECT id FROM t_128595_lc_dist WHERE '' = s ORDER BY id;
SELECT 'lc a';
SELECT id FROM t_128595_lc_dist WHERE s = 'a' ORDER BY id;
SELECT 'lc or';
SELECT id FROM t_128595_lc_dist WHERE s = '' OR s = 'a' ORDER BY id;

SELECT 'fixed =';
SELECT id FROM t_128595_fs_dist WHERE s = '' ORDER BY id;
SELECT 'fixed empty()';
SELECT id FROM t_128595_fs_dist WHERE empty(s) ORDER BY id;
SELECT 'fixed a';
SELECT id FROM t_128595_fs_dist WHERE s = 'a' ORDER BY id;

-- `!= ''` is `notEmpty` and does not pin one shard.
SELECT id FROM t_128595_str_dist WHERE s != '' ORDER BY id; -- { serverError UNABLE_TO_SKIP_UNUSED_SHARDS }
SELECT id FROM t_128595_lc_dist WHERE s != '' ORDER BY id; -- { serverError UNABLE_TO_SKIP_UNUSED_SHARDS }

DROP TABLE t_128595_str_dist;
DROP TABLE shard_0.{CLICKHOUSE_DATABASE:Identifier};
DROP TABLE shard_1.{CLICKHOUSE_DATABASE:Identifier};
DROP TABLE t_128595_lc_dist;
DROP TABLE shard_0.{CLICKHOUSE_DATABASE_1:Identifier};
DROP TABLE shard_1.{CLICKHOUSE_DATABASE_1:Identifier};
DROP TABLE t_128595_fs_dist;
DROP TABLE shard_0.{CLICKHOUSE_DATABASE_2:Identifier};
DROP TABLE shard_1.{CLICKHOUSE_DATABASE_2:Identifier};
