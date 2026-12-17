#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A state of `groupArraySorted` with a limit above 1000000 written by the `Field`-backed function of a version before
# `UUID2` can keep up to `2 * limit - 1` values. The column-backed function for `Dynamic` must read it.
# The state is built by hand: the number of values (1000002 as VarUInt), then for each value the flag of a value
# and its binary `Dynamic` serialization (the `UInt64` type code 0x04 and 8 bytes).

STATE_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_group_array_sorted_state.bin"

${CLICKHOUSE_LOCAL} --query "
    SELECT concat(unhex('C2843D'), arrayStringConcat(groupArray(concat(char(1), char(4), reinterpretAsFixedString(1000001 - number)))))
    FROM numbers(1000002) FORMAT RawBLOB" > "${STATE_FILE}"

${CLICKHOUSE_LOCAL} --query "
    SELECT length(r), r[1], r[-1]
    FROM (SELECT finalizeAggregation(s) AS r FROM file('${STATE_FILE}', RowBinary, 's AggregateFunction(groupArraySorted(1000001), Dynamic)'))"

rm -f "${STATE_FILE}"
