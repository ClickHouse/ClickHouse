#!/usr/bin/env bash
# Tags: no-fasttest, no-ordinary-database, use-rocksdb, no-random-detach
# Tag no-fasttest: In fasttest, ENABLE_LIBRARIES=0, so rocksdb engine is not enabled by default
# Tag no-ordinary-database: EmbeddedRocksDB sometimes cannot lock its file in an Ordinary database
# Tag use-rocksdb: the test needs the EmbeddedRocksDB table engine
# Tag no-random-detach: the test checks the counters of `system.rocksdb`, which start from zero in a reattached table

# Two properties of `system.rocksdb`, neither of which any other test checks.
#
# 1. `system_events_show_zero_values` (docs/reference/settings/session-settings/system.mdx
#    #system_events_show_zero_values: "Allows to select zero-valued events"). With the setting off a
#    counter that is still zero produces no row at all; with the setting on it produces a row with
#    value 0. A counter that is not zero is listed either way, with the same value.
# 2. A table is listed only for a user who may see it with `SHOW TABLES`
#    (docs/reference/statements/grant.mdx: `SHOW TABLES` is a TABLE-level privilege, and "A user has
#    the SHOW privilege if it has any other privilege concerning the specified table ... or
#    database"). A table-level grant shows that one table; a database-level `SHOW TABLES` grant
#    shows every rocksdb table of that database.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="$CLICKHOUSE_DATABASE"
DB_SHOWN="${CLICKHOUSE_DATABASE}_shown"
USR="u_${CLICKHOUSE_DATABASE}"

# `optimize_for_bulk_insert = 0` so that the INSERT goes through the write path and
# `number.keys.written` counts the two rows instead of staying zero behind an ingested SST file.
$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE ${DB_SHOWN};
    CREATE TABLE ${DB}.rocks_a (key UInt64, value String) ENGINE = EmbeddedRocksDB PRIMARY KEY key
        SETTINGS optimize_for_bulk_insert = 0;
    CREATE TABLE ${DB}.rocks_b (key UInt64, value String) ENGINE = EmbeddedRocksDB PRIMARY KEY key;
    CREATE TABLE ${DB_SHOWN}.rocks_a (key UInt64, value String) ENGINE = EmbeddedRocksDB PRIMARY KEY key;
    CREATE TABLE ${DB_SHOWN}.rocks_b (key UInt64, value String) ENGINE = EmbeddedRocksDB PRIMARY KEY key;
    INSERT INTO ${DB}.rocks_a VALUES (1, 'a'), (2, 'b');
    CREATE USER ${USR} NOT IDENTIFIED;
    GRANT SELECT ON system.rocksdb TO ${USR};
    GRANT SELECT ON ${DB}.rocks_a TO ${USR};
    GRANT SHOW TABLES ON ${DB_SHOWN}.* TO ${USR};
"

# The user has no global SHOW TABLES grant, so every row of system.rocksdb is access-checked.
$CLICKHOUSE_CLIENT --user "${USR}" -q "
    SELECT 'zero_counter_rows_off', count() FROM system.rocksdb
        WHERE database = '${DB}' AND table = 'rocks_a' AND name = 'number.keys.updated'
        SETTINGS system_events_show_zero_values = 0;
    SELECT 'zero_counter_rows_on', count() FROM system.rocksdb
        WHERE database = '${DB}' AND table = 'rocks_a' AND name = 'number.keys.updated'
        SETTINGS system_events_show_zero_values = 1;
    SELECT 'zero_counter_value_on', value FROM system.rocksdb
        WHERE database = '${DB}' AND table = 'rocks_a' AND name = 'number.keys.updated'
        SETTINGS system_events_show_zero_values = 1;
    SELECT 'keys_written_off', value FROM system.rocksdb
        WHERE database = '${DB}' AND table = 'rocks_a' AND name = 'number.keys.written'
        SETTINGS system_events_show_zero_values = 0;
    SELECT 'keys_written_on', value FROM system.rocksdb
        WHERE database = '${DB}' AND table = 'rocks_a' AND name = 'number.keys.written'
        SETTINGS system_events_show_zero_values = 1;
    SELECT 'table_level_grant', table FROM system.rocksdb WHERE database = '${DB}'
        GROUP BY table ORDER BY table SETTINGS system_events_show_zero_values = 1;
    SELECT 'database_level_grant', table FROM system.rocksdb WHERE database = '${DB_SHOWN}'
        GROUP BY table ORDER BY table SETTINGS system_events_show_zero_values = 1;
    SELECT 'no_such_database', count() FROM system.rocksdb WHERE database = '${DB}_absent'
        SETTINGS system_events_show_zero_values = 1;
"

# The default user has the global SHOW TABLES grant, so both tables of the database show up.
$CLICKHOUSE_CLIENT -q "
    SELECT 'unrestricted_user', table FROM system.rocksdb WHERE database = '${DB}'
        GROUP BY table ORDER BY table SETTINGS system_events_show_zero_values = 1;
"

$CLICKHOUSE_CLIENT -q "
    DROP USER ${USR};
    DROP TABLE ${DB}.rocks_a;
    DROP TABLE ${DB}.rocks_b;
    DROP DATABASE ${DB_SHOWN};
"
