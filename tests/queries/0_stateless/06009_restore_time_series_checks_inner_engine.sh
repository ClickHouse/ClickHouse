#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


# `RESTORE` refuses a `TimeSeries` table whose inner samples table cannot merge its rows, whose inner table has a
# column of a wrong type, or whose version has no external targets but one is given, as `CREATE` does. Such a backup is emulated by changing the metadata.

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

cp "${dir}/backup/metadata/default/ts.sql" "${dir}/ts.sql.orig"
restore_with_replaced() # pattern, replacement, expected error, replace function
{
    $CLICKHOUSE_LOCAL --param_metadata="${dir}/backup/metadata/default/ts.sql" --param_orig="${dir}/ts.sql.orig" \
        --param_pattern="$1" --param_replacement="$2" -q "
        SET engine_file_truncate_on_insert = 1;
        INSERT INTO FUNCTION file({metadata:String}, 'RawBLOB')
            SELECT ${4:-replaceOne}(raw_blob, {pattern:String}, {replacement:String}) FROM file({orig:String}, 'RawBLOB')"
    grep -c -F "$2" "${dir}/backup/metadata/default/ts.sql"

    $CLICKHOUSE_LOCAL -q "
        SET allow_experimental_time_series_table = 1;
        RESTORE TABLE ts AS restored FROM File('${dir}/backup/') SETTINGS structure_only = 1 FORMAT Null; -- { serverError $3 }
        -- \`ts\` and its 5 inner tables only.
        SELECT count() FROM system.tables WHERE database = currentDatabase();
        " "${local_args[@]}"
}

restore_with_replaced 'SAMPLES INNER ENGINE = AggregatingMergeTree' 'SAMPLES INNER ENGINE = ReplacingMergeTree' INCORRECT_QUERY
restore_with_replaced '`metric_name` LowCardinality(String), `tags`' '`metric_name` AggregateFunction(sum, UInt64), `tags`' BAD_TYPE_OF_FIELD
restore_with_replaced ' METRIC FAMILIES INNER UUID .*$' ' METRIC FAMILIES default.ext' INCORRECT_QUERY replaceRegexpOne
