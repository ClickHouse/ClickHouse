-- The settings `enable_database_overlay` and `enable_database_cluster` are enabled by default.
-- When a setting is disabled, a new database with that engine is refused,
-- while a database that exists is loaded from its stored definition.

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};

CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x;
INSERT INTO t VALUES (1);

SELECT name, default, tier FROM system.settings WHERE name IN ('enable_database_overlay', 'enable_database_cluster') ORDER BY name;

-- `Overlay`: available without a setting.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Overlay({CLICKHOUSE_DATABASE:String});
SELECT 'Overlay', x FROM {CLICKHOUSE_DATABASE_1:Identifier}.t;

SET enable_database_overlay = 0;

-- The database that exists keeps working, and it is attached from its stored definition.
SELECT 'Overlay, disabled', x FROM {CLICKHOUSE_DATABASE_1:Identifier}.t;
DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
SELECT 'Overlay after ATTACH', x FROM {CLICKHOUSE_DATABASE_1:Identifier}.t;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

-- A new database is refused, also with a full definition in `ATTACH`.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Overlay({CLICKHOUSE_DATABASE:String}); -- { serverError SUPPORT_IS_DISABLED }
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Overlay({CLICKHOUSE_DATABASE:String}); -- { serverError SUPPORT_IS_DISABLED }

-- `PARALLEL WITH` runs its queries as internal ones, and they are checked too.
DROP TABLE IF EXISTS no_such_table PARALLEL WITH CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Overlay({CLICKHOUSE_DATABASE:String}); -- { serverError SUPPORT_IS_DISABLED }

SELECT count() FROM system.databases WHERE name = {CLICKHOUSE_DATABASE_1:String};

-- `Cluster`: the setting of the other engine does not affect it.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Cluster(test_shard_localhost, {CLICKHOUSE_DATABASE:String});
SELECT 'Cluster', x FROM {CLICKHOUSE_DATABASE_1:Identifier}.t;

SET enable_database_overlay = 1, enable_database_cluster = 0;

SELECT 'Cluster, disabled', x FROM {CLICKHOUSE_DATABASE_1:Identifier}.t;
DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
SELECT 'Cluster after ATTACH', x FROM {CLICKHOUSE_DATABASE_1:Identifier}.t;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Cluster(test_shard_localhost, {CLICKHOUSE_DATABASE:String}); -- { serverError SUPPORT_IS_DISABLED }
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Cluster(test_shard_localhost, {CLICKHOUSE_DATABASE:String}); -- { serverError SUPPORT_IS_DISABLED }

SELECT count() FROM system.databases WHERE name = {CLICKHOUSE_DATABASE_1:String};

DROP TABLE t;
