#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: `ATTACH TABLE ... FROM` is not supported there.

# When an `INSERT` into a persistent `Join` table fails, the in-memory state is rebuilt from the backup files of the
# table. The rebuild must reject a file whose blocks have a key of another type than the table, the same way as the
# load of the table does, instead of passing such a block to the hash table of the declared key type.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE}"
NAME="${CLICKHOUSE_TEST_UNIQUE_NAME}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS join_rebuild_other_type"
    rm -rf "$DIR"
}

trap cleanup EXIT

# The files of a table are blocks in the Native format, compressed, and the table loads them only if there is a `tmp` directory.
mkdir -p "$DIR/join/tmp"
$CLICKHOUSE_LOCAL -q "SELECT 'old' AS k FORMAT Native" | $CLICKHOUSE_COMPRESSOR > "$DIR/join/1.bin"

$CLICKHOUSE_CLIENT -q "ATTACH TABLE join_rebuild_other_type FROM '$NAME/join' (k String) ENGINE = Join(ANY, LEFT, k) SETTINGS max_rows_in_join = 1"
$CLICKHOUSE_CLIENT -q "SELECT k FROM join_rebuild_other_type"

# Replace the committed backup with a block of another key type, then make an `INSERT` fail on the size limit, so that
# the table rebuilds its state from that backup. `ATTACH` has moved the files into the directory of the table.
TABLE_DIR=$($CLICKHOUSE_CLIENT -q "
    SELECT (SELECT path FROM system.disks WHERE name = 'default') || data_paths[1]
    FROM system.tables WHERE database = currentDatabase() AND name = 'join_rebuild_other_type'")
$CLICKHOUSE_LOCAL -q "SELECT toUInt64(123) AS k FORMAT Native" | $CLICKHOUSE_COMPRESSOR > "$TABLE_DIR/1.bin"
$CLICKHOUSE_CLIENT -q "INSERT INTO join_rebuild_other_type VALUES ('new')" 2>&1 | grep -o -m1 "SET_SIZE_LIMIT_EXCEEDED"

# The server is still alive, and the state that could not be rebuilt is not visible.
$CLICKHOUSE_CLIENT -q "SELECT 'alive'"
$CLICKHOUSE_CLIENT -q "SELECT k FROM join_rebuild_other_type" 2>&1 | grep -o -m1 "NOT_INITIALIZED"
