#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# RESTORE of a backup whose marks file has a mark with 0 rows before its last mark fails with a data-level error.

dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${dir:?}"
mkdir -p "${dir}"
trap 'rm -rf "${dir:?}"' EXIT
local_args=(--path="${dir}/data" -- --backups.allowed_path="${dir}/backup")

function check()
{
    local table=$1 settings=$2 marks_extension=$3

    $CLICKHOUSE_LOCAL -q "
        CREATE TABLE ${table} (x UInt64) ENGINE = MergeTree ORDER BY x
            SETTINGS index_granularity = 2, compress_marks = 0, ${settings};
        INSERT INTO ${table} SELECT number FROM numbers(5);
        BACKUP TABLE ${table} TO File('${dir}/backup/${table}/') FORMAT Null;
        RESTORE TABLE ${table} AS ${table}_ok FROM File('${dir}/backup/${table}/') FORMAT Null;
        SELECT '${table}', count(), sum(x) FROM ${table}_ok;
        " "${local_args[@]}"

    # On a case-insensitive filesystem (macOS) the stream file names of a Wide part are hashed, so find the marks file by its extension.
    local marks=("${dir}/backup/${table}/data/default/${table}/all_1_1_0/"*."${marks_extension}")
    [ "${#marks[@]}" -eq 1 ] || echo "expected one .${marks_extension} file, found: ${marks[*]}"

    # A mark of a part with one UInt64 column is 16 bytes of offsets followed by 8 bytes of rows: zero the rows of the first mark.
    $CLICKHOUSE_LOCAL --param_marks="${marks[0]}" --param_copy="${dir}/marks_copy" -q "
        SET engine_file_truncate_on_insert = 1;
        INSERT INTO FUNCTION file({copy:String}, 'RawBLOB')
            SELECT concat(substring(raw_blob, 1, 16), repeat(char(0), 8), substring(raw_blob, 25)) FROM file({marks:String}, 'RawBLOB');
        INSERT INTO FUNCTION file({marks:String}, 'RawBLOB') SELECT * FROM file({copy:String}, 'RawBLOB')"

    output=$($CLICKHOUSE_LOCAL -q "RESTORE TABLE ${table} AS ${table}_bad FROM File('${dir}/backup/${table}/') FORMAT Null" "${local_args[@]}" 2>&1)
    echo "${output}" | grep -o -m1 'BACKUP_DAMAGED'
    echo "${output}" | grep -c 'a mark with 0 rows is not the last mark' ||:
    echo "${output}" | grep -c 'Cannot append mark after final' ||:
}

check compact "min_bytes_for_wide_part = '1G', write_marks_for_substreams_in_compact_parts = 1" mrk4
check wide "min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0" mrk2
