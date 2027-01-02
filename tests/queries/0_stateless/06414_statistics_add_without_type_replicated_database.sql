-- Tags: zookeeper, need-query-parameters
-- need-query-parameters: the name of the second database is a query parameter.

-- The other replicas of a `Replicated` database may have another default of `auto_statistics_types`,
-- so the query in the DDL log must contain the types which the initiator has chosen.

SET allow_statistics = 1;
SET distributed_ddl_output_mode = 'none';

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Replicated('/test/' || currentDatabase() || '/06414', 's1', 'r1');
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t (id UInt64, arr Array(UInt64)) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = 'basic, uniq_v2';
ALTER TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t ADD STATISTICS id, arr;

SELECT extract(replaceRegexpAll(value, '\\s+', ' '), 'ADD STATISTICS id.*arr TYPE \\w+')
FROM system.zookeeper
WHERE path = '/test/' || currentDatabase() || '/06414/log' AND value LIKE '%ADD STATISTICS%';

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
