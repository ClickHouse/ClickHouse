#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


# `RESTORE` refuses a `TimeSeries` table whose inner samples table cannot merge its rows, as `CREATE` does. Such a
# backup is emulated by changing the inner engine in the metadata.

dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${dir:?}"
mkdir -p "${dir}"
trap 'rm -rf "${dir:?}"' EXIT
local_args=(--path="${dir}/data" -- --backups.allowed_path="${dir}/backup")

$CLICKHOUSE_LOCAL -q "
    SET allow_experimental_time_series_table = 1;
    CREATE TABLE ts ENGINE = TimeSeries;
    BACKUP TABLE ts TO File('${dir}/backup/') SETTINGS structure_only = 1 FORMAT Null;
    " "${local_args[@]}"

$CLICKHOUSE_LOCAL --param_metadata="${dir}/backup/metadata/default/ts.sql" --param_copy="${dir}/ts.sql" -q "
    SET engine_file_truncate_on_insert = 1;
    INSERT INTO FUNCTION file({copy:String}, 'RawBLOB')
        SELECT replaceOne(raw_blob, 'SAMPLES INNER ENGINE = AggregatingMergeTree', 'SAMPLES INNER ENGINE = ReplacingMergeTree')
        FROM file({metadata:String}, 'RawBLOB');
    INSERT INTO FUNCTION file({metadata:String}, 'RawBLOB') SELECT * FROM file({copy:String}, 'RawBLOB')"
grep -c 'SAMPLES INNER ENGINE = ReplacingMergeTree' "${dir}/backup/metadata/default/ts.sql"

$CLICKHOUSE_LOCAL -q "
    SET allow_experimental_time_series_table = 1;
    RESTORE TABLE ts AS restored FROM File('${dir}/backup/') SETTINGS structure_only = 1 FORMAT Null; -- { serverError INCORRECT_QUERY }
    SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE '%restored%';
    " "${local_args[@]}"
