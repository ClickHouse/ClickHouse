#!/usr/bin/env bash

# A part whose `columns.txt` does not match its files is corrupted data: reading it fails with
# CORRUPTED_DATA, not with a logical error (which aborts debug builds).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORKING_DIR="${CLICKHOUSE_TMP}/06373_part_missing_stream_corrupted_data"

# Writes one part of `t` with the given column and detaches it, runs the given statement on the
# table, edits the `columns.txt` of the part with the given sed expression, attaches the part and
# reads it with the given query.
function check()
{
    local column=$1
    local part_settings=$2
    local insert=$3
    local edit=$4
    local query=$5
    local alter=$6

    rm -rf "${WORKING_DIR}"
    mkdir -p "${WORKING_DIR}"

    ${CLICKHOUSE_LOCAL} --path "${WORKING_DIR}" --multiquery -q "
        CREATE TABLE t (k UInt64, ${column}) ENGINE = MergeTree ORDER BY k
        SETTINGS ${part_settings}, min_bytes_for_full_part_storage = 0;
        INSERT INTO t ${insert};
        ALTER TABLE t DETACH PARTITION ID 'all';
        ${alter}
    " </dev/null

    sed -i "${edit}" "$(find "${WORKING_DIR}" -path '*/detached/*' -name columns.txt)"

    ${CLICKHOUSE_LOCAL} --path "${WORKING_DIR}" --multiquery -q "
        ALTER TABLE t ATTACH PARTITION ID 'all';
        ${query} FORMAT Null;
    " </dev/null 2>&1 | grep -o -m1 'CORRUPTED_DATA'

    rm -rf "${WORKING_DIR}"
}

WIDE="min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0"
COMPACT="min_bytes_for_wide_part = '1G', min_rows_for_wide_part = '1G'"

# A renamed `Tuple` element: the files of the part keep the old name.
check "tup Tuple(a Nullable(UInt32), b String)" "${WIDE}" "SELECT number, (number, toString(number)) FROM numbers(10)" \
    's/Tuple(a Nullable(UInt32)/Tuple(c Nullable(UInt32)/' "SELECT * FROM t"

# A replaced `Variant` alternative: the discriminators refer to values that the part does not have.
# The column, then its `UInt64` subcolumn, with the table changed to the type of the edited part.
# A removed alternative: the discriminators refer to an alternative that the type does not have.
VARIANT="v Variant(String, UInt32)"
VARIANT_INSERT="SELECT number, if(number % 2, number::UInt32::Variant(String, UInt32), concat('s', toString(number))::Variant(String, UInt32)) FROM numbers(10)"
VARIANT_EDIT='s/Variant(String, UInt32)/Variant(String, UInt64)/'
for part_settings in "${WIDE}" "${COMPACT}"
do
    check "${VARIANT}" "${part_settings}" "${VARIANT_INSERT}" "${VARIANT_EDIT}" "SELECT * FROM t"
    check "${VARIANT}" "${part_settings}" "${VARIANT_INSERT}" "${VARIANT_EDIT}" "SELECT v.UInt64 FROM t" \
        "ALTER TABLE t DROP COLUMN v; ALTER TABLE t ADD COLUMN v Variant(String, UInt64);"
    check "${VARIANT}" "${part_settings}" "${VARIANT_INSERT}" 's/Variant(String, UInt32)/Variant(String)/' "SELECT * FROM t"
done
