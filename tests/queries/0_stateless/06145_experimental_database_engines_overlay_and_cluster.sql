-- The `Overlay` and `Cluster` database engines are experimental: a new database needs a setting.
-- A database that exists is loaded from its stored definition without the setting.

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};

CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x;
INSERT INTO t VALUES (1);

SET enable_database_overlay = 0, enable_database_cluster = 0;

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Overlay({CLICKHOUSE_DATABASE:String}); -- { serverError SUPPORT_IS_DISABLED }
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Overlay({CLICKHOUSE_DATABASE:String}); -- { serverError SUPPORT_IS_DISABLED }
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Cluster(test_shard_localhost, {CLICKHOUSE_DATABASE:String}); -- { serverError SUPPORT_IS_DISABLED }
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Cluster(test_shard_localhost, {CLICKHOUSE_DATABASE:String}); -- { serverError SUPPORT_IS_DISABLED }

-- `PARALLEL WITH` runs its queries as internal ones, and they are checked too.
DROP TABLE IF EXISTS no_such_table PARALLEL WITH CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Overlay({CLICKHOUSE_DATABASE:String}); -- { serverError SUPPORT_IS_DISABLED }

-- The setting of one engine does not allow the other one.
SET enable_database_cluster = 1;
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Overlay({CLICKHOUSE_DATABASE:String}); -- { serverError SUPPORT_IS_DISABLED }
SET enable_database_cluster = 0, enable_database_overlay = 1;
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Cluster(test_shard_localhost, {CLICKHOUSE_DATABASE:String}); -- { serverError SUPPORT_IS_DISABLED }
SET enable_database_overlay = 0;

SELECT count() FROM system.databases WHERE name = {CLICKHOUSE_DATABASE_1:String};

SET enable_database_overlay = 1;
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Overlay({CLICKHOUSE_DATABASE:String});
SET enable_database_overlay = 0;
SELECT 'Overlay', x FROM {CLICKHOUSE_DATABASE_1:Identifier}.t;
DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
SELECT 'Overlay after ATTACH', x FROM {CLICKHOUSE_DATABASE_1:Identifier}.t;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

SET enable_database_cluster = 1;
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Cluster(test_shard_localhost, {CLICKHOUSE_DATABASE:String});
SET enable_database_cluster = 0;
SELECT 'Cluster', x FROM {CLICKHOUSE_DATABASE_1:Identifier}.t;
DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
SELECT 'Cluster after ATTACH', x FROM {CLICKHOUSE_DATABASE_1:Identifier}.t;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

SELECT name, tier FROM system.settings WHERE name IN ('enable_database_overlay', 'enable_database_cluster') ORDER BY name;
