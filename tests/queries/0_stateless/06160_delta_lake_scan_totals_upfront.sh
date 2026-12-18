#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: delta-kernel-rs and MinIO are not in fast test
# Tag no-msan: delta-kernel-rs is not built with MSan

# A read of a Delta Lake table reports how much it has to read, the rows and the bytes of the data files
# left after pruning, from the Delta log: once, soon after the query starts, not as the data files are opened.
# https://github.com/ClickHouse/ClickHouse/issues/132967
#
# In 26.8 a read of a Delta Lake table does not report the number of rows of the data files as they are opened,
# so the total number of rows is 0 whenever the totals are not reported up front.
#
# The reads are not distributed (`enable_parallel_replicas = 0`): a read distributed over replicas reports
# the totals as the data files are opened.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ROOT="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
trap 'rm -rf "${ROOT}"' EXIT
rm -rf "${ROOT}"

FILES=20
ROWS=100

# The data file `i` holds the values of `x` from 1000 * i, and is the partition `p = i`.
# The table `no_stats` has the same files, and the Delta log has no statistics for one of them.
queries=""
for table in t no_stats; do
    for i in $(seq 0 $((FILES - 1))); do
        queries+="INSERT INTO FUNCTION file('${ROOT}/${table}/f${i}.parquet', Parquet, 'x Int64') SELECT 1000 * ${i} + number FROM numbers(${ROWS});"
    done
done
${CLICKHOUSE_CLIENT} --query "${queries}"

# Hand-written Delta logs: the Delta writer of ClickHouse makes no partitions and no statistics of columns.
# Prints the size of all the data files of a table, and of the files 1 and 2.
read -r TOTAL_BYTES TWO_FILES_BYTES < <(python3 - "${ROOT}" "${FILES}" "${ROWS}" <<'EOF'
import json, os, sys

root, files, rows = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])

def write_log(table, has_stats):
    schema = {"type": "struct", "fields": [
        {"name": "x", "type": "long", "nullable": True, "metadata": {}},
        {"name": "p", "type": "integer", "nullable": True, "metadata": {}}]}
    actions = [
        {"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}},
        {"metaData": {"id": table, "format": {"provider": "parquet", "options": {}}, "schemaString": json.dumps(schema),
                      "partitionColumns": ["p"], "configuration": {}, "createdTime": 1600000000000}}]
    sizes = []
    for i in range(files):
        path = f"f{i}.parquet"
        sizes.append(os.path.getsize(os.path.join(root, table, path)))
        add = {"path": path, "partitionValues": {"p": str(i)}, "size": sizes[-1], "modificationTime": 1600000000000, "dataChange": True}
        if has_stats(i):
            add["stats"] = json.dumps({
                "numRecords": rows, "minValues": {"x": 1000 * i}, "maxValues": {"x": 1000 * i + rows - 1}, "nullCount": {"x": 0}})
        actions.append({"add": add})
    os.makedirs(os.path.join(root, table, "_delta_log"))
    with open(os.path.join(root, table, "_delta_log", "00000000000000000000.json"), "w") as log:
        for action in actions:
            log.write(json.dumps(action) + "\n")
    return sizes

sizes = write_log("t", lambda i: True)
write_log("no_stats", lambda i: i != 3)
print(sum(sizes), sizes[1] + sizes[2])
EOF
)

T="deltaLakeLocal('${ROOT}/t')"
NO_STATS="deltaLakeLocal('${ROOT}/no_stats')"

# total_rows <settings> <query>: the total number of rows to read that the query has reported by its end.
function total_rows()
{
    ${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}&wait_end_of_query=1&enable_parallel_replicas=0&$1" -d "$2" \
        | grep -i '^X-ClickHouse-Summary' | grep -o '"total_rows_to_read":"[0-9]*"'
}

# running_totals <name> <table> <settings>: runs a query that takes two seconds for every data file, and prints
# what `system.processes` tells about it the first time it has the totals: the total number of rows, whether
# the total number of bytes is the size of all the data files, and whether less than a half of the rows is read.
function running_totals()
{
    local query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_$1"
    # shellcheck disable=SC2086
    ${CLICKHOUSE_CLIENT} $3 --query_id "${query_id}" --max_threads 1 --enable_parallel_replicas 0 \
        --query "SELECT sum(x + sleepEachRow(0.02)) FROM $2 FORMAT Null" > /dev/null 2>&1 &
    local client_pid=$!

    local totals=""
    for _ in {1..300}; do
        totals=$(${CLICKHOUSE_CLIENT} --query "
            SELECT total_rows_approx, total_bytes_approx = ${TOTAL_BYTES}, read_rows <= $((FILES * ROWS / 2))
            FROM system.processes
            WHERE current_database = currentDatabase() AND query_id = '${query_id}' AND (total_rows_approx > 0 OR total_bytes_approx > 0)")
        [ -n "${totals}" ] && break
        # The query has ended without the totals: there is nothing to wait for.
        kill -0 "${client_pid}" 2> /dev/null || break
        sleep 0.1
    done
    echo "${totals}"

    ${CLICKHOUSE_CLIENT} --query "KILL QUERY WHERE query_id = '${query_id}' SYNC FORMAT Null"
    wait
}

for upfront in 1 0; do
    echo "delta_lake_report_scan_totals_upfront = ${upfront}"
    settings="delta_lake_report_scan_totals_upfront=${upfront}"

    echo "all files"
    total_rows "${settings}" "SELECT sum(x) FROM ${T}"
    echo "partitions pruned by delta-kernel"
    total_rows "${settings}" "SELECT sum(x) FROM ${T} WHERE p IN (1, 2)"
    echo "partitions pruned by ClickHouse"
    total_rows "${settings}&delta_lake_enable_engine_predicate=0" "SELECT sum(x) FROM ${T} WHERE p IN (1, 2)"
    echo "files pruned by their statistics"
    total_rows "${settings}" "SELECT sum(x) FROM ${T} WHERE x < 2050"
    echo "a filter by _file"
    total_rows "${settings}" "SELECT sum(x) FROM ${T} WHERE _file = 'f5.parquet'"
    # Not a sum over the files that have `numRecords`.
    echo "a file without numRecords"
    total_rows "${settings}" "SELECT sum(x) FROM ${NO_STATS}"
    echo "the file without numRecords is pruned"
    total_rows "${settings}" "SELECT sum(x) FROM ${NO_STATS} WHERE p != 3"
done

# A table keeps the snapshot between queries. The first read without a filter collects the statistics
# of the snapshot, and the next one takes the totals from them.
${CLICKHOUSE_CLIENT} --query "CREATE TABLE t_delta ENGINE = DeltaLakeLocal('${ROOT}/t')"
echo "a table, all files, twice"
total_rows "" "SELECT sum(x) FROM t_delta"
total_rows "" "SELECT sum(x) FROM t_delta"
echo "a table, partitions pruned"
total_rows "" "SELECT sum(x) FROM t_delta WHERE p IN (1, 2)"
${CLICKHOUSE_CLIENT} --query "DROP TABLE t_delta"

echo "a running query"
running_totals "t" "${T}" ""
echo "a running query, a file without numRecords"
running_totals "no_stats" "${NO_STATS}" ""

# The counterpart of the total number of bytes: the size of the data files a query is done with.
${CLICKHOUSE_CLIENT} --query_id "${CLICKHOUSE_TEST_UNIQUE_NAME}_all" --enable_parallel_replicas 0 --query "SELECT sum(x) FROM ${T} FORMAT Null"
${CLICKHOUSE_CLIENT} --query_id "${CLICKHOUSE_TEST_UNIQUE_NAME}_two" --enable_parallel_replicas 0 --query "SELECT sum(x) FROM ${T} WHERE p IN (1, 2) FORMAT Null"
${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
echo "finished objects"
${CLICKHOUSE_CLIENT} --query "
    SELECT
        ProfileEvents['ObjectStorageFinishedObjectsBytes'] = if(query_id = '${CLICKHOUSE_TEST_UNIQUE_NAME}_all', ${TOTAL_BYTES}, ${TWO_FILES_BYTES})
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
        AND query_id IN ('${CLICKHOUSE_TEST_UNIQUE_NAME}_all', '${CLICKHOUSE_TEST_UNIQUE_NAME}_two')
    ORDER BY query_id"

# The same table in S3, read with a listing batch of two data files. The listing of the data files then waits
# for the read, and gets to the last file only by the end of the query: another pass over the Delta log counts the totals.
S3_DIR="${CLICKHOUSE_TEST_UNIQUE_NAME}/t"
queries=""
for file in "_delta_log/00000000000000000000.json" $(seq -f 'f%g.parquet' 0 $((FILES - 1))); do
    queries+="INSERT INTO FUNCTION s3(s3_conn, filename = '${S3_DIR}/${file}', format = RawBLOB, structure = 'data String')
        SELECT data FROM file('${ROOT}/t/${file}', RawBLOB, 'data String') SETTINGS s3_truncate_on_insert = 1;"
done
${CLICKHOUSE_CLIENT} --enable_parallel_replicas 0 --query "${queries}"
S3="deltaLake(s3_conn, filename = '${S3_DIR}/')"

echo "s3, all files"
total_rows "s3_list_object_keys_size=2" "SELECT sum(x) FROM ${S3}"
echo "s3, partitions pruned by ClickHouse"
total_rows "s3_list_object_keys_size=2&delta_lake_enable_engine_predicate=0" "SELECT sum(x) FROM ${S3} WHERE p < 5"
echo "s3, a running query"
running_totals "s3" "${S3}" "--s3_list_object_keys_size 2"
