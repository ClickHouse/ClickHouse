-- Tags: no-fasttest
-- Tag justification:
--   no-fasttest: the `MySQL`, `MaterializedPostgreSQL` and `DataLakeCatalog` database engines are
--                not registered in the fast test build, which configures `-DENABLE_LIBRARIES=0`
--                (their registrations are under `#if USE_MYSQL`, `#if USE_LIBPQXX` and
--                `#if USE_AVRO && USE_PARQUET`).

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};

SELECT '--- a name that is not a setting at all is rejected ---';

-- The ordinary spelling, which every database engine already refused.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic
SETTINGS not_a_setting_at_all = 1; -- { serverError UNKNOWN_SETTING }

-- `name = DEFAULT` is parsed into a different payload of the SETTINGS clause than `name = value`.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic
SETTINGS max_tables = 10, not_a_setting_at_all = DEFAULT; -- { serverError UNKNOWN_SETTING }

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic
SETTINGS not_a_setting_at_all = DEFAULT; -- { serverError UNKNOWN_SETTING }

-- `param_x = ...` is parsed into a third payload, which no database engine reads.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic
SETTINGS max_tables = 10, param_not_a_setting = 1; -- { serverError UNKNOWN_SETTING }

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic
SETTINGS param_not_a_setting = 1; -- { serverError UNKNOWN_SETTING }

-- A clause without an `ENGINE` describes the `Atomic` engine filled in by the interpreter.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier}
SETTINGS not_a_setting_at_all = DEFAULT; -- { serverError UNKNOWN_SETTING }

SELECT '--- a setting of a different database engine is rejected ---';

-- `logs_to_keep` is a setting of `Replicated` only, and is no query setting, so the lookup being
-- per-engine rather than a union of all engines is what this arm measures.
SELECT count() FROM system.settings WHERE name = 'logs_to_keep';
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic
SETTINGS logs_to_keep = DEFAULT; -- { serverError UNKNOWN_SETTING }

SELECT '--- a setting of the engine is still accepted in the reset form ---';

-- `engine_full` reads the stored clause back, so it is also the oracle for the reset being persisted:
-- where an accepted reset ends up is decided by the SETTINGS split, not by this check.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic
SETTINGS max_tables = DEFAULT;
SELECT engine_full FROM system.databases WHERE name = {CLICKHOUSE_DATABASE_1:String};
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

SELECT '--- a query setting is still accepted in the reset form ---';

-- `max_threads` is hoisted onto the query context, which empties the clause, so nothing is stored.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic
SETTINGS max_threads = DEFAULT;
SELECT engine_full FROM system.databases WHERE name = {CLICKHOUSE_DATABASE_1:String};
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

SELECT '--- the second engine that accepts these settings behaves the same ---';

SET allow_deprecated_database_ordinary = 1;

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Ordinary
SETTINGS not_a_setting_at_all = DEFAULT; -- { serverError UNKNOWN_SETTING }

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Ordinary
SETTINGS max_tables = DEFAULT;
SELECT engine_full FROM system.databases WHERE name = {CLICKHOUSE_DATABASE_1:String};
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

SELECT '--- every other engine that accepts settings behaves the same ---';

-- The check runs before the creator, so none of these hosts or paths is ever contacted; an acceptance
-- control for them would need the real service, so only the rejection is asserted here. A `{...}` in a
-- `Replicated` path is expanded as a macro rather than as a query parameter, so this one stays a literal.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Replicated('/clickhouse/databases/probe_br', 's1', 'r1')
SETTINGS not_a_setting_at_all = DEFAULT; -- { serverError UNKNOWN_SETTING }

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Replicated('/clickhouse/databases/probe_br', 's1', 'r1')
SETTINGS param_not_a_setting = 1; -- { serverError UNKNOWN_SETTING }

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = MySQL('h:3306', 'd', 'u', 'p')
SETTINGS not_a_setting_at_all = DEFAULT; -- { serverError UNKNOWN_SETTING }

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = DataLakeCatalog('http://h:8181/v1')
SETTINGS not_a_setting_at_all = DEFAULT; -- { serverError UNKNOWN_SETTING }

-- The experimental gate (`InterpreterCreateQuery.cpp:411-417`) fires before the check, so it has to be
-- opened for this arm to reach it at all.
SET allow_experimental_database_materialized_postgresql = 1;

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = MaterializedPostgreSQL('h:5432', 'd', 'u', 'p')
SETTINGS not_a_setting_at_all = DEFAULT; -- { serverError UNKNOWN_SETTING }

SELECT '--- an ON CLUSTER create is rejected too ---';

-- The initiator only enqueues it, so the clause is judged on the host that runs the queue entry.
-- `FORMAT Null` keeps that host's status row, which repeats the error, out of the output.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ON CLUSTER test_shard_localhost ENGINE = Atomic
SETTINGS not_a_setting_at_all = DEFAULT FORMAT Null; -- { serverError UNKNOWN_SETTING }

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ON CLUSTER test_shard_localhost ENGINE = Atomic
SETTINGS param_not_a_setting = 1 FORMAT Null; -- { serverError UNKNOWN_SETTING }

SELECT '--- throw_on_unknown_storage_setting = 0 accepts both spellings, also through compatibility ---';

SET throw_on_unknown_storage_setting = 0;
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic
SETTINGS not_a_setting_at_all = DEFAULT, param_not_a_setting = 1;
SELECT engine_full FROM system.databases WHERE name = {CLICKHOUSE_DATABASE_1:String};
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

-- The ordinary spelling is refused by the engine itself, as before this check existed.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic
SETTINGS not_a_setting_at_all = 1; -- { serverError UNKNOWN_SETTING }
SET throw_on_unknown_storage_setting = DEFAULT;

SET compatibility = '26.9';
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic
SETTINGS not_a_setting_at_all = DEFAULT;
SELECT engine_full FROM system.databases WHERE name = {CLICKHOUSE_DATABASE_1:String};
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
