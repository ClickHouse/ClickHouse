#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


# Servers before 25.12 stored the implicit minmax indices as regular ones, also in backups. Such a backup is emulated
# by adding the index to the definition in a new backup, and it is restored with the implicit index only.

dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${dir:?}"
mkdir -p "${dir}"
trap 'rm -rf "${dir:?}"' EXIT
local_args=(--path="${dir}/data" -- --backups.allowed_path="${dir}/backup")

$CLICKHOUSE_LOCAL -q "
    CREATE TABLE t (x Int32) ENGINE = MergeTree ORDER BY tuple() SETTINGS add_minmax_index_for_numeric_columns = 1;
    INSERT INTO t VALUES (1);
    BACKUP TABLE t TO File('${dir}/backup/') FORMAT Null;
    " "${local_args[@]}"

$CLICKHOUSE_LOCAL --param_metadata="${dir}/backup/metadata/default/t.sql" --param_copy="${dir}/t.sql" -q "
    SET engine_file_truncate_on_insert = 1;
    INSERT INTO FUNCTION file({copy:String}, 'RawBLOB')
        SELECT replaceOne(raw_blob, '\`x\` Int32', '\`x\` Int32,\n    INDEX auto_minmax_index_x x TYPE minmax GRANULARITY 1') FROM file({metadata:String}, 'RawBLOB');
    INSERT INTO FUNCTION file({metadata:String}, 'RawBLOB') SELECT * FROM file({copy:String}, 'RawBLOB')"
grep -c 'INDEX auto_minmax_index_x' "${dir}/backup/metadata/default/t.sql"

$CLICKHOUSE_LOCAL -q "
    RESTORE TABLE t AS restored FROM File('${dir}/backup/') FORMAT Null;
    SELECT x FROM restored;
    SELECT name FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 'restored';
    " "${local_args[@]}"
