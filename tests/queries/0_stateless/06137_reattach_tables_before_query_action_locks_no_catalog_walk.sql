-- Tags: no-replicated-database
-- Tag no-replicated-database: tables of `Replicated` databases are not reattached.

-- `reattach_tables_before_query_execution_probability` checks the action locks before reattaching each table. It must not walk
-- the tables of all databases for that, because the walk waits for the mutex of every database, held by its DDL.

SET reattach_tables_before_query_execution_probability = 0;

-- A `GenerateRandom` table without a seed chooses a new seed when it is attached, which shows that the tables were reattached.
CREATE TABLE gen (x UInt64) ENGINE = GenerateRandom;
CREATE TABLE seen (n UInt8, x UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE stopped (x UInt64) ENGINE = MergeTree ORDER BY x;
SYSTEM STOP MERGES stopped;

INSERT INTO seen SELECT 1, x FROM gen LIMIT 1 SETTINGS max_threads = 1;
SELECT 'reattach' FORMAT Null SETTINGS reattach_tables_before_query_execution_probability = 1;
INSERT INTO seen SELECT 2, x FROM gen LIMIT 1 SETTINGS max_threads = 1;
SELECT 'reattached', uniqExact(x) = 2 FROM seen;

SYSTEM FLUSH LOGS query_log;
-- Only the tables of the current database are listed, not those of `system` for each checked table.
SELECT 'tables enumerated', ProfileEvents['DatabaseTablesEnumerated'] < (SELECT count() FROM system.tables WHERE database = 'system')
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND query LIKE 'SELECT \'reattach\' FORMAT Null%';

SYSTEM START MERGES stopped;
