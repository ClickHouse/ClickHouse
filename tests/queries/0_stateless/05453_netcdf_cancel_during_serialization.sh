#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The `NetCDF` format buffers the whole result and serializes it at the end of the query, where the
# executor no longer looks at the cancellation of the query. A query that is killed while the file
# is being written must stop, not deliver the rest of the file.

# Both cases run at the same time, so the test waits for the slow clients only once.
CASES=(numbers strings)
QUERIES=(
    # 4194304 values of 8 bytes are 32 MiB of data.
    "SELECT number AS x FROM numbers(4194304) FORMAT NetCDF"
    # 512 strings of 64 KiB are 32 MiB of data in only a few rows.
    "SELECT repeat('x', 65536) AS x FROM numbers(512) SETTINGS max_block_size = 16 FORMAT NetCDF"
)
# The size of the data in the complete file.
FULL_SIZE=33554432

PIDS=()
for i in "${!CASES[@]}"
do
    OUT=${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_netcdf_cancel_${CASES[$i]}.nc
    rm -f "$OUT"
    # The client reads slowly, so the server is still writing the file when the query is killed.
    ${CLICKHOUSE_CURL} -sS --limit-rate 1M \
        "${CLICKHOUSE_URL}&query_id=${CLICKHOUSE_DATABASE}_netcdf_cancel_${CASES[$i]}&http_wait_end_of_query=0" \
        -d "${QUERIES[$i]}" -o "$OUT" 2>/dev/null &
    PIDS+=($!)
done

# Wait for the output of every query to start.
for i in "${!CASES[@]}"
do
    OUT=${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_netcdf_cancel_${CASES[$i]}.nc
    while [ ! -s "$OUT" ] && kill -0 "${PIDS[$i]}" 2>/dev/null
    do
        sleep 0.1
    done
done

# `KILL QUERY SYNC` returns only when the queries have stopped. If the serialization did not look
# at the cancellation, a query would send the whole file before it stops.
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" \
    -d "KILL QUERY WHERE query_id LIKE '${CLICKHOUSE_DATABASE}\\_netcdf\\_cancel\\_%' SYNC FORMAT Null"

# Do not wait for the slow clients to drain what is already buffered in the sockets.
for i in "${!CASES[@]}"
do
    kill "${PIDS[$i]}" 2>/dev/null
    wait "${PIDS[$i]}"
    rm -f "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_netcdf_cancel_${CASES[$i]}.nc"
done

${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "
    SELECT replaceOne(query_id, '${CLICKHOUSE_DATABASE}_netcdf_cancel_', ''), type, exception_code,
        ProfileEvents['NetworkSendBytes'] < ${FULL_SIZE}
    FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id LIKE '${CLICKHOUSE_DATABASE}\\_netcdf\\_cancel\\_%'
        AND type != 'QueryStart' AND event_date >= yesterday()
    ORDER BY query_id"
