#!/usr/bin/env bash

# A `Compact` part whose `columns_substreams.txt` misses a substream of a column is corrupted data: reading
# a subcolumn fails with CORRUPTED_DATA, not with a logical error (which aborts debug builds).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORKING_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"

# Writes one part of `t` with the given column and detaches it, edits the `columns_substreams.txt` of the
# part with the given sed expression, attaches the part and reads it with the given query.
# Prints the error code of the line with the given message.
function check()
{
    local column=$1
    local insert=$2
    local edit=$3
    local query=$4
    local message=$5

    rm -rf "${WORKING_DIR}"
    mkdir -p "${WORKING_DIR}"

    ${CLICKHOUSE_LOCAL} --path "${WORKING_DIR}" --multiquery -q "
        CREATE TABLE t (k UInt64, ${column}) ENGINE = MergeTree ORDER BY k
        SETTINGS min_bytes_for_wide_part = '1G', min_rows_for_wide_part = '1G', min_bytes_for_full_part_storage = 0,
            write_marks_for_substreams_in_compact_parts = 1;
        INSERT INTO t ${insert};
        ALTER TABLE t DETACH PARTITION ID 'all';
    " </dev/null

    sed -i "${edit}" "$(find "${WORKING_DIR}" -path '*/detached/*' -name columns_substreams.txt)"

    ${CLICKHOUSE_LOCAL} --path "${WORKING_DIR}" --multiquery -q "
        ALTER TABLE t ATTACH PARTITION ID 'all';
        ${query} FORMAT Null;
    " </dev/null 2>&1 | grep -F -m1 "${message}" | grep -o 'CORRUPTED_DATA'

    rm -rf "${WORKING_DIR}"
}

# The array sizes are looked up when the order of the subcolumns is determined.
check "m Map(String, UInt64)" "SELECT number, map('a', number) FROM numbers(10)" \
    's/^\tm\.size0$/\tm.size9/' "SELECT m.keys FROM t" "Unexpected substream m.size0 for column m"

# The structure of a `Dynamic` column is looked up when its prefix is read.
check "d Dynamic" "SELECT number, toString(number)::Dynamic FROM numbers(10)" \
    's/^\td\.dynamic_structure$/\td.dynamic_structurf/' "SELECT d.String FROM t" "Cannot get position for substream d.dynamic_structure"
