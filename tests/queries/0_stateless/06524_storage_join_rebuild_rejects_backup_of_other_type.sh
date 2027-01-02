#!/usr/bin/env bash

# When an `INSERT` into a persistent `Join` table fails, the in-memory state is rebuilt from the backup files of the
# table. The rebuild must reject a file whose blocks have a key of another type than the table, the same way as the
# load of the table does, instead of passing such a block to the hash table of the declared key type.
#
# The test replaces a backup file of a running table, so it uses `clickhouse-local` with its own `--path` instead of
# modifying the data directory of the server.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$DIR"
trap 'rm -rf "$DIR"' EXIT

$CLICKHOUSE_LOCAL --path "$DIR" -q "
    CREATE TABLE join_rebuild_other_type (k String) ENGINE = Join(ANY, LEFT, k) SETTINGS max_rows_in_join = 1;
    INSERT INTO join_rebuild_other_type VALUES ('old');"

# The files of a table are blocks in the Native format, compressed.
$CLICKHOUSE_LOCAL --path "$DIR" -q "SELECT toUInt64(123) AS k FORMAT Native" | $CLICKHOUSE_COMPRESSOR > "$DIR/other_type.bin"

TABLE_DIR="$DIR/$($CLICKHOUSE_LOCAL --path "$DIR" -q "
    SELECT data_paths[1] FROM system.tables WHERE database = currentDatabase() AND name = 'join_rebuild_other_type'")"
BACKUP_FILE=$(cd "$TABLE_DIR" && ls -- *.bin)

# Replace the committed backup with a block of another key type while the table is loaded (a restart would reject the
# file on load), then make an `INSERT` fail on the size limit, so that the table rebuilds its state from that backup.
# The process is still alive afterwards, and the state that could not be rebuilt is not visible.
$CLICKHOUSE_LOCAL --path "$DIR" -q "
    SELECT k FROM join_rebuild_other_type;
    INSERT INTO FUNCTION file('$TABLE_DIR$BACKUP_FILE', 'RawBLOB') SELECT * FROM file('$DIR/other_type.bin', 'RawBLOB')
        SETTINGS engine_file_truncate_on_insert = 1;
    INSERT INTO join_rebuild_other_type VALUES ('new'); -- { serverError SET_SIZE_LIMIT_EXCEEDED }
    SELECT 'alive';
    SELECT k FROM join_rebuild_other_type; -- { serverError NOT_INITIALIZED }"
