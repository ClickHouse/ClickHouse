-- Tags: zookeeper

SET distributed_ddl_output_mode = 'none_only_active';
SET enable_materialized_cte = 1;
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier}
ENGINE = Replicated('/clickhouse/06076/' || currentDatabase(), 's1', 'r1');
-- Keep the metadata in Keeper when dropping `r1`. Detaching an empty replica
-- reserves no table UUIDs on this server, so the new replica can restore them.
CREATE DATABASE {CLICKHOUSE_DATABASE_2:Identifier}
ENGINE = Replicated('/clickhouse/06076/' || currentDatabase(), 's1', 'empty');
SYSTEM SYNC DATABASE REPLICA {CLICKHOUSE_DATABASE_2:Identifier};
DETACH DATABASE {CLICKHOUSE_DATABASE_2:Identifier} SYNC;
USE {CLICKHOUSE_DATABASE_1:Identifier};

CREATE VIEW v SQL SECURITY INVOKER AS
WITH
    `my m` AS MATERIALIZED (SELECT generateUUIDv4() AS u),
    d AS (SELECT u FROM `my m`)
SELECT a.x IN `my m` AS bare, a.x IN (`my m`) AS wrapped
FROM d AS a(x);

CREATE MATERIALIZED VIEW mv ENGINE = Memory SQL SECURITY DEFINER AS
WITH m AS MATERIALIZED (SELECT 2 AS x)
SELECT a.x AS k, a.x IN m AS hit FROM m AS a;
USE {CLICKHOUSE_DATABASE:Identifier};

-- `SHOW CREATE` reparses the definition. Check the actual `ATTACH` statements
-- used for recovery instead, normalizing only the generated UUIDs.
SELECT replaceRegexpAll(value, '[0-9a-f-]{36}', '<uuid>')
FROM system.zookeeper
WHERE path = '/clickhouse/06076/' || currentDatabase() || '/metadata' AND name IN ('v', 'mv')
ORDER BY name FORMAT TSVRaw;

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier}
ENGINE = Replicated('/clickhouse/06076/' || currentDatabase(), 's1', 'r2');
SYSTEM SYNC DATABASE REPLICA {CLICKHOUSE_DATABASE_1:Identifier};
SELECT * FROM {CLICKHOUSE_DATABASE_1:Identifier}.v;
SELECT count() FROM {CLICKHOUSE_DATABASE_1:Identifier}.mv;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
ATTACH DATABASE {CLICKHOUSE_DATABASE_2:Identifier};
SYSTEM SYNC DATABASE REPLICA {CLICKHOUSE_DATABASE_2:Identifier};
DROP DATABASE {CLICKHOUSE_DATABASE_2:Identifier} SYNC;
