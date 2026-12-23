-- Tags: zookeeper, no-replicated-database
-- no-replicated-database: this test explicitly issues plain ON CLUSTER DDL on a regular database.

SET distributed_ddl_output_mode = 'throw';
SET allow_suspicious_aggregate_function_version_0 = 0;

-- The initiator checks the definition before enqueueing it, because a DDL worker does not.
CREATE TABLE t_refused ON CLUSTER test_shard_localhost (s AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))) ENGINE = Memory FORMAT Null; -- { serverError BAD_ARGUMENTS }

-- The initiator of `RESTORE ... ON CLUSTER` resolves a table function as the hosts do, with the setting.
SET allow_suspicious_aggregate_function_version_0 = 1;
CREATE TABLE tr (k UInt8, s AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))) AS redis('127.0.0.1:1', 'k', 'k UInt8, s AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))');
BACKUP TABLE tr TO Disk('backups', {CLICKHOUSE_DATABASE_1:String}) FORMAT Null;
SET allow_suspicious_aggregate_function_version_0 = 0;
RESTORE TABLE tr AS tr_restored ON CLUSTER test_shard_localhost FROM Disk('backups', {CLICKHOUSE_DATABASE_1:String}) FORMAT Null;
SELECT name FROM system.tables WHERE database = currentDatabase() AND name = 'tr_restored';
DROP TABLE tr;
DROP TABLE tr_restored;
