#!/usr/bin/env bash
# A flush of asynchronous inserts writes the data of clients with different quota buckets at once. A client whose bucket
# is exhausted gets `QUOTA_EXCEEDED` for its own insert only: the inserts of the other clients in the same flush are written.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Quotas and users are server-global entities, so scope the names to this test's database.
U="user_06136_${CLICKHOUSE_DATABASE}"
Q="quota_06136_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U}"
}
cleanup

${CLICKHOUSE_CLIENT} -q "CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${U}"
${CLICKHOUSE_CLIENT} -q "GRANT INSERT ON ${CLICKHOUSE_DATABASE}.t TO ${U}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q} KEYED BY client_key FOR INTERVAL 100 YEAR MAX written_rows = 2 TO ${U}"

# The inserts stay in the queue until the flush is forced: the timeout is long and not adaptive.
URL="${CLICKHOUSE_URL}&user=${U}&async_insert=1&wait_for_async_insert=1&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_min_ms=600000&async_insert_busy_timeout_max_ms=600000&query=INSERT+INTO+t+FORMAT+JSONEachRow"

# Runs the inserts given as pairs of a quota key and the data, all in one flush if nothing else flushes the queue in
# between, and prints what every client got.
insert_together()
{
    local keys=()
    while [ $# -gt 0 ]
    do
        keys+=("$1")
        ${CLICKHOUSE_CURL} -sS "${URL}&quota_key=$1" -d "$2" > "${CLICKHOUSE_TMP}/06136_$1.out" 2>&1 &
        shift 2
    done

    # Wait until every insert is either in the queue or finished: an insert into an exhausted bucket is rejected when
    # it is submitted. If another test flushes the whole queue meanwhile, the inserts are never in the queue together,
    # and that is fine as well: what a client gets does not depend on what its insert is flushed with.
    for _ in $(seq 1 100)
    do
        running=$(jobs -r | wc -l)
        queued=$(${CLICKHOUSE_CLIENT} -q "SELECT sum(length(entries.query_id)) FROM system.asynchronous_inserts WHERE database = currentDatabase() AND table = 't'")
        [ "${queued}" -ge "${running}" ] && break
        sleep 0.1
    done

    # An insert that gets into the queue after a flush waits for the next one.
    while [ -n "$(jobs -r)" ]
    do
        ${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE t"
        sleep 0.1
    done
    wait

    for key in "${keys[@]}"
    do
        echo "${key}: $(grep -o -m1 'QUOTA_EXCEEDED' "${CLICKHOUSE_TMP}/06136_${key}.out" || echo 'inserted')"
        rm -f "${CLICKHOUSE_TMP}/06136_${key}.out"
    done
}

echo "the insert of the client b exceeds the bucket of b"
insert_together a '{"x":1} {"x":2}' b '{"x":3} {"x":4} {"x":5}' c '{"x":6}'
${CLICKHOUSE_CLIENT} -q "SELECT groupArray(x) FROM (SELECT x FROM t ORDER BY x)"

echo "the bucket of b is exhausted, the insert of a exceeds the bucket of a, the bucket of c has room for one row"
insert_together a '{"x":7}' b '{"x":8}' c '{"x":9}'
${CLICKHOUSE_CLIENT} -q "SELECT groupArray(x) FROM (SELECT x FROM t ORDER BY x)"

# The rows of a rejected insert stay charged, as for a synchronous insert.
echo "the key, written_rows"
${CLICKHOUSE_CLIENT} -q "SELECT quota_key, written_rows FROM system.quotas_usage WHERE quota_name = '${Q}' AND quota_key IN ('a', 'b', 'c') ORDER BY ALL"

cleanup
