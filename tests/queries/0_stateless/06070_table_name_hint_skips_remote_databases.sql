-- The hint for a missing table searches the other databases for a similar name. A remote database lists its tables by
-- querying another server, and an `Overlay` database lists the tables of its sources, so that search must skip both.

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_2:Identifier};
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};

CREATE TABLE t (x UInt8) ENGINE = Memory;

-- 127.0.0.2 is not an address of this server, so listing this database is a query over TCP (to this same server).
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Remote('127.0.0.2', {CLICKHOUSE_DATABASE:String}, 'default', '');
CREATE DATABASE {CLICKHOUSE_DATABASE_2:Identifier} ENGINE = Overlay({CLICKHOUSE_DATABASE_1:String});

SET show_remote_databases_in_system_tables = 1;

-- Control: an explicit listing of the remote database does send a query to the remote server, and the check below sees it.
SELECT name FROM system.tables WHERE database = {CLICKHOUSE_DATABASE_1:String} AND 'remote_listing_probe' != '';

SELECT * FROM table_name_hint_probe_missing; -- { serverError UNKNOWN_TABLE }

SYSTEM FLUSH LOGS query_log;

SELECT 'explicit listing', count() > 0 FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND NOT is_initial_query AND initial_query_id IN (
    SELECT query_id FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND is_initial_query AND type = 'QueryFinish'
        AND query LIKE '%remote_listing_probe%' AND query NOT LIKE '%system.query_log%');

SELECT 'hint', count() FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND NOT is_initial_query AND initial_query_id IN (
    SELECT query_id FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND is_initial_query AND type = 'ExceptionBeforeStart'
        AND query LIKE '%table_name_hint_probe_missing%' AND query NOT LIKE '%system.query_log%');

DROP DATABASE {CLICKHOUSE_DATABASE_2:Identifier};
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
