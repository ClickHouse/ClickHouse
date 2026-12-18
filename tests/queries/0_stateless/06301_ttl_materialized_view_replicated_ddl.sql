-- Tags: zookeeper, need-query-parameters

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier}
    ENGINE = Replicated('/clickhouse/ttl_06301/{database}', 's1', 'r1') FORMAT Null;
USE {CLICKHOUSE_DATABASE_1:Identifier};
CREATE TABLE ttl_src (v UInt64) ENGINE = MergeTree ORDER BY v FORMAT Null;
CREATE TABLE input (d DateTime, v UInt64) ENGINE = Memory FORMAT Null;
CREATE MATERIALIZED VIEW mv (d DateTime, v UInt64)
    ENGINE = MergeTree ORDER BY d
    TTL d + INTERVAL 1 SECOND DELETE WHERE v IN ttl_src
    AS SELECT d, v FROM input FORMAT Null;

-- The follower receives the queued definition, before the initiator creates the inner table.
SELECT count()
FROM system.zookeeper
WHERE path = concat('/clickhouse/ttl_06301/', currentDatabase(), '/log')
    AND position(value, 'CREATE MATERIALIZED VIEW') > 0
    AND position(value, currentDatabase() || '.ttl_src') > 0;

USE {CLICKHOUSE_DATABASE:Identifier};
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
