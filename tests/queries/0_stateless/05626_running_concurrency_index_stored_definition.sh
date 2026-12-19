#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A secondary index over a non-deterministic function is refused in a new definition, but a table an
# earlier version stored with such an index still loads.

$CLICKHOUSE_CLIENT -q "CREATE TABLE legacy_index (a UInt64, s DateTime, e DateTime, INDEX i runningConcurrency(s, e) TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY a; -- { serverError BAD_ARGUMENTS }"

# The stored table is emulated in a clickhouse-local data directory: a table with a deterministic index
# is created, its stored definition is rewritten, and the next start loads it.
$CLICKHOUSE_LOCAL --path="${CLICKHOUSE_TMP:?}/05626_data" -q "CREATE TABLE legacy_index (a UInt64, s DateTime, e DateTime, INDEX i s TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY a SETTINGS add_minmax_index_for_numeric_columns = 0"
$CLICKHOUSE_LOCAL --param_metadata="${CLICKHOUSE_TMP:?}/05626_data/metadata/default/legacy_index.sql" --param_copy="${CLICKHOUSE_TMP:?}/05626_data.sql" -q "
    SET engine_file_truncate_on_insert = 1;
    INSERT INTO FUNCTION file({copy:String}, 'RawBLOB')
        SELECT replaceOne(raw_blob, 'INDEX i s TYPE minmax', 'INDEX i runningConcurrency(s, e) TYPE minmax') FROM file({metadata:String}, 'RawBLOB');
    INSERT INTO FUNCTION file({metadata:String}, 'RawBLOB') SELECT * FROM file({copy:String}, 'RawBLOB')"
$CLICKHOUSE_LOCAL --path="${CLICKHOUSE_TMP:?}/05626_data" -q "
    SELECT expr FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 'legacy_index';
    SELECT 'legacy index attaches', count() FROM legacy_index"
rm -rf "${CLICKHOUSE_TMP:?}/05626_data" "${CLICKHOUSE_TMP:?}/05626_data.sql"
