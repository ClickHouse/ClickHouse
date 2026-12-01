-- Tags: shard

-- `INSERT` does not check the table before sending the query, so the shard has to report which table is missing.

SET skip_unavailable_shards = 1, prefer_localhost_replica = 0, enable_parallel_replicas = 0;
SET parallel_distributed_insert_select = 2, distributed_foreground_insert = 1;

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};

CREATE TABLE t (x UInt8) ENGINE = Memory AS SELECT 1;
CREATE TABLE dist AS t ENGINE = Distributed(test_shard_localhost, currentDatabase(), t);
CREATE TABLE no_table AS t ENGINE = Distributed(test_shard_localhost, currentDatabase(), `ab.sent`);
CREATE TABLE no_table_in_default_database AS t ENGINE = Distributed(test_shard_localhost, '', `absent.05642`);
CREATE TABLE no_database AS t ENGINE = Distributed(test_shard_localhost, {CLICKHOUSE_DATABASE_1:Identifier}, t);

INSERT INTO no_table VALUES (1);
INSERT INTO no_table SELECT x FROM dist;
INSERT INTO dist SELECT x FROM no_table;
INSERT INTO no_table_in_default_database VALUES (1);
INSERT INTO dist SELECT x FROM no_table_in_default_database;
INSERT INTO no_database VALUES (1);
INSERT INTO dist SELECT x FROM no_database;

INSERT INTO dist SELECT x FROM dist WHERE x IN (SELECT x FROM {CLICKHOUSE_DATABASE:Identifier}.t2); -- { serverError UNKNOWN_TABLE }
INSERT INTO dist SELECT x FROM dist WHERE x IN (SELECT x FROM {CLICKHOUSE_DATABASE_1:Identifier}.t); -- { serverError UNKNOWN_DATABASE }

-- The shard has its table in the default database, a table of the same name is missing in another database.
CREATE OR REPLACE TABLE default.{CLICKHOUSE_DATABASE:Identifier} AS t;
CREATE TABLE in_default_database AS t ENGINE = Distributed(test_shard_localhost, '', currentDatabase());
INSERT INTO dist SELECT x FROM in_default_database WHERE x IN (SELECT x FROM {CLICKHOUSE_DATABASE:Identifier}.{CLICKHOUSE_DATABASE:Identifier}); -- { serverError UNKNOWN_TABLE }
DROP TABLE default.{CLICKHOUSE_DATABASE:Identifier};

SELECT count() FROM t;
