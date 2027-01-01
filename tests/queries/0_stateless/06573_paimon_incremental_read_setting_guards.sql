-- Tags: no-fasttest
-- Tag no-fasttest: the Paimon table engines are registered only with USE_AVRO, which fasttest disables

-- The guards and the macro expansion of the Paimon incremental read settings.
-- Documented in docs/reference/engines/table-engines/integrations/paimon.mdx:
--   "paimon_keeper_path - Keeper path for incremental read state. Must be set and unique per table;
--    supports macros such as {database}, {table}, {uuid}."
--   "paimon_replica_name - Replica name for incremental read state. Must be set and unique per replica"
-- and "Incremental read requires paimon_keeper_path to be set and unique per table."

SET enable_paimon_storage_engine = 1;

-- A Memory database gives its tables no UUID, so {uuid} cannot be expanded there while {table} can.
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Memory;

-- Both settings must be specified: an empty paimon_keeper_path is rejected,
-- although the setting itself is present in SETTINGS.
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_guard (a Int32) ENGINE = PaimonLocal('06573_no_such_paimon_table')
SETTINGS paimon_incremental_read = 1, paimon_keeper_path = '', paimon_replica_name = 'r1'
; -- { serverError BAD_ARGUMENTS }

-- The same for an empty paimon_replica_name, with the keeper path given.
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_guard (a Int32) ENGINE = PaimonLocal('06573_no_such_paimon_table')
SETTINGS paimon_incremental_read = 1, paimon_keeper_path = '/clickhouse/tables/t_guard', paimon_replica_name = ''
; -- { serverError BAD_ARGUMENTS }

-- paimon_incremental_read is present but switched off: no guard applies and the
-- macros of the two settings are kept as written.
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_paimon_off (a Int32) ENGINE = PaimonLocal('06573_no_such_paimon_table')
SETTINGS paimon_incremental_read = 0, paimon_keeper_path = '/clickhouse/tables/{table}/cursor', paimon_replica_name = 'rep_{table}';

-- Incremental read on in a database without table UUIDs: {uuid} is rejected.
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_paimon_uuid (a Int32) ENGINE = PaimonLocal('06573_no_such_paimon_table')
SETTINGS paimon_incremental_read = 1, paimon_keeper_path = '/clickhouse/tables/{uuid}', paimon_replica_name = 'r1'
; -- { serverError BAD_ARGUMENTS }

-- Incremental read on: {table} is expanded in both settings and the expanded
-- values are stored in the table definition.
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_paimon_on (a Int32) ENGINE = PaimonLocal('06573_no_such_paimon_table')
SETTINGS paimon_incremental_read = 1, paimon_keeper_path = '/clickhouse/tables/{table}/cursor', paimon_replica_name = 'rep_{table}';

SELECT
    name,
    extract(engine_full, 'paimon_keeper_path = \'([^\']*)\'') AS keeper_path,
    extract(engine_full, 'paimon_replica_name = \'([^\']*)\'') AS replica_name
FROM system.tables
WHERE database = currentDatabase() || '_1'
ORDER BY name;

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
