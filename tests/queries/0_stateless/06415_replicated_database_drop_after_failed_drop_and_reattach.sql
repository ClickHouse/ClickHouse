-- Tags: zookeeper, no-parallel, need-query-parameters
-- no-parallel: enables a global failpoint.

-- A `DROP` of a `Replicated` database that failed after marking its replica `DROPPED` must be finished by a
-- later `DROP`, even after the database was detached and attached again. Otherwise the replica stays in Keeper
-- and a new database on the same path, shard and replica fails with `REPLICA_ALREADY_EXISTS`.

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_2:Identifier} SYNC;

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Replicated('/test/' || currentDatabase() || '/06415', 's1', 'r1');

SYSTEM ENABLE FAILPOINT database_replicated_drop_before_removing_keeper_failed;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC; -- { serverError KEEPER_EXCEPTION }
SYSTEM DISABLE FAILPOINT database_replicated_drop_before_removing_keeper_failed;

DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;

SELECT count() FROM system.zookeeper WHERE path = '/test/' || currentDatabase() || '/06415/replicas';

CREATE DATABASE {CLICKHOUSE_DATABASE_2:Identifier} ENGINE = Replicated('/test/' || currentDatabase() || '/06415', 's1', 'r1');
SELECT name FROM system.zookeeper WHERE path = '/test/' || currentDatabase() || '/06415/replicas';

DROP DATABASE {CLICKHOUSE_DATABASE_2:Identifier} SYNC;
