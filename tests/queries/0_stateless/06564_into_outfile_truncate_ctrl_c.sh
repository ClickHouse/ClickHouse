#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Ctrl+C (SIGINT) during `INTO OUTFILE ... TRUNCATE` must keep the old file: the result is incomplete.

function interrupt_export()
{
    local name=$1
    shift
    local file="${CLICKHOUSE_TEST_UNIQUE_NAME}_${name}.out"
    echo "old content" > "${CLICKHOUSE_TMP}/${file}"

    "$@" -q "
        SELECT number, sleepEachRow(0.5) FROM numbers(100)
        INTO OUTFILE '${CLICKHOUSE_TMP}/${file}' TRUNCATE
        FORMAT TSV SETTINGS max_block_size = 1" &
    local client_pid=$!

    # Wait until a part of the result is in the temporary file.
    local start=$SECONDS
    while (( SECONDS - start < 60 )); do
        [ -n "$(find "$CLICKHOUSE_TMP" -name "tmp_*.${file}" -size +0)" ] && break
        sleep 0.1
    done

    kill -INT "$client_pid"
    wait "$client_pid"
    echo "$name: client exited with $?"
    echo "$name: temporary files left: $(find "$CLICKHOUSE_TMP" -name "tmp_*.${file}" | wc -l)"
    echo "$name: first line: $(head -n 1 "${CLICKHOUSE_TMP}/${file}")"
    echo "$name: has all 100 rows: $(( $(wc -l < "${CLICKHOUSE_TMP}/${file}") == 100 ))"
    rm -f "${CLICKHOUSE_TMP}/${file}"
}

# shellcheck disable=SC2086
interrupt_export client $CLICKHOUSE_CLIENT
# shellcheck disable=SC2086
interrupt_export local $CLICKHOUSE_LOCAL
# This setting asks for the partial result, so it replaces the old file.
# shellcheck disable=SC2086
interrupt_export partial_result $CLICKHOUSE_CLIENT --partial_result_on_first_cancel 1
