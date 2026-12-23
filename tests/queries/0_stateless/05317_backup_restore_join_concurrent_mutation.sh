#!/usr/bin/env bash
# Tags: no-fasttest
# A RESTORE into a Join table while a DELETE mutation of the table runs must not lose the restored rows:
# the mutation replaces the data with what it read, so the restore has to wait for it.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

backup_name="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE join_src (k UInt64, v UInt64) ENGINE = Join(ANY, LEFT, k);
    INSERT INTO join_src VALUES (1, 10);
    BACKUP TABLE join_src TO $backup_name FORMAT Null;
    CREATE TABLE join_dst (k UInt64, v UInt64) ENGINE = Join(ANY, LEFT, k);
    INSERT INTO join_dst VALUES (2, 20);
"

# The mutation reads the table for 3 seconds before it replaces the data; the restore starts meanwhile.
$CLICKHOUSE_CLIENT -q "
    ALTER TABLE join_dst DELETE WHERE k = 2 AND sleepEachRow(3) = 0 SETTINGS allow_nondeterministic_mutations = 1
" &
sleep 1
$CLICKHOUSE_CLIENT -q "RESTORE TABLE join_src AS join_dst FROM $backup_name SETTINGS allow_non_empty_tables = 1 FORMAT Null"
wait

$CLICKHOUSE_CLIENT -q "SELECT 'after restore', joinGet(join_dst, 'v', toUInt64(1)), joinGet(join_dst, 'v', toUInt64(2))"
$CLICKHOUSE_CLIENT -q "DETACH TABLE join_dst"
$CLICKHOUSE_CLIENT -q "ATTACH TABLE join_dst"
$CLICKHOUSE_CLIENT -q "SELECT 'reattached', joinGet(join_dst, 'v', toUInt64(1)), joinGet(join_dst, 'v', toUInt64(2))"

$CLICKHOUSE_CLIENT -q "DROP TABLE join_src; DROP TABLE join_dst;"
