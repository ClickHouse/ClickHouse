#!/usr/bin/env bash

# A `set` index granule that does not match the type of its column is corrupted data: index analysis
# fails with CORRUPTED_DATA or CANNOT_READ_ALL_DATA, not with a logical error (which aborts debug builds).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORKING_DIR="${CLICKHOUSE_TMP}/06415_set_index_granule_corrupted_data"

# Writes one part of `t` with the given column and a `set` index on it, and detaches it. Then changes
# the type of the column in the table and in the `columns.txt` of the part, so the index granule of the
# part keeps the bytes of the old type. Attaches the part and analyzes the index with a query that
# reads no column data.
function check()
{
    local name=$1
    local old_type=$2
    local new_type=$3
    local values=$4
    local condition=$5
    local bulk=$6

    rm -rf "${WORKING_DIR}"
    mkdir -p "${WORKING_DIR}"

    ${CLICKHOUSE_LOCAL} --path "${WORKING_DIR}" --multiquery -q "
        CREATE TABLE t (k UInt64, ${name} ${old_type}, INDEX i ${name} TYPE set(10) GRANULARITY 1)
        ENGINE = MergeTree ORDER BY k;
        INSERT INTO t VALUES ${values};
        ALTER TABLE t DETACH PARTITION ID 'all';
        ALTER TABLE t MODIFY COLUMN ${name} ${new_type};
    " </dev/null

    sed -i "s/^\`${name}\` .*/\`${name}\` ${new_type}/" "$(find "${WORKING_DIR}" -path '*/detached/*' -name columns.txt)"

    ${CLICKHOUSE_LOCAL} --path "${WORKING_DIR}" --multiquery -q "
        ALTER TABLE t ATTACH PARTITION ID 'all';
        EXPLAIN indexes = 1 SELECT count() FROM t WHERE ${condition}
        SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0,
            secondary_indices_enable_bulk_filtering = ${bulk}
        FORMAT Null;
    " </dev/null 2>&1 | grep -o -m1 -E 'CORRUPTED_DATA|CANNOT_READ_ALL_DATA'

    rm -rf "${WORKING_DIR}"
}

for bulk in 0 1
do
    # The null map reads one row and the nested column none.
    check "c" "String" "Nullable(String)" "(1, '')" "c = 'x'" "${bulk}"
    # The first element of the tuple reads one row and the second none.
    check "c" "Tuple(a String, b String)" "Tuple(a UInt16, b String)" "(1, ('', ''))" "c = (1, 'x')" "${bulk}"
    # A column of a plain type reads fewer rows than the granule has.
    check "c" "UInt8" "UInt16" "(1, 5), (2, 7)" "c = 1" "${bulk}"
done

# The typed path of `JSON` reads fewer rows than the granule has.
check "c" "JSON(a String)" "JSON(a UInt16)" "(1, '{\"a\": \"\"}')" "c = '{\"a\": 1}'::JSON(a UInt16)" 0
