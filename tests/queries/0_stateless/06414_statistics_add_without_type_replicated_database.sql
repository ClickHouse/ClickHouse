-- Tags: zookeeper, need-query-parameters
-- need-query-parameters: the name of the second database is a query parameter.

-- The replicas of a `Replicated` database may have different defaults of `auto_statistics_types`, so `TYPE` is required.

SET allow_statistics = 1;
SET distributed_ddl_output_mode = 'none';

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Replicated('/test/' || currentDatabase() || '/06414', 's1', 'r1');
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t (id UInt64, x UInt64) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = 'basic';

ALTER TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t (ADD COLUMN y UInt64), (ADD STATISTICS x); -- { serverError NOT_IMPLEMENTED }
ALTER TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t ADD STATISTICS x TYPE basic;
SELECT name, statistics FROM system.columns WHERE database = {CLICKHOUSE_DATABASE_1:String} AND table = 't' ORDER BY name;

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
