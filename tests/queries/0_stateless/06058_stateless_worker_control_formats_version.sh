#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs the stateless worker endpoint of the test configuration.

# Every request about a query on a stateless worker carries the formats version of the initiator, so the worker answers in
# what the initiator reads. A request without one reads what version 1 reads.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

echo "-- worker: no version and the known versions get a reply, an unknown version is refused."
# The cleanup of a query the worker does not know changes nothing.
url="${CLICKHOUSE_URL_INTERSERVER}?endpoint=stateless_worker/localhost&compress=false&operation=cleanup_query&query_id=${CLICKHOUSE_DATABASE}_no_such_query&token=none"
for version in "" "&formats_version=1" "&formats_version=2" "&formats_version=1000"
do
    code=$(${CLICKHOUSE_CURL} -sS -o "${CLICKHOUSE_TMP}/reply" -w '%{http_code}' "${url}${version}")
    echo "${version:-no version}: ${code} $(grep -a -o -m1 'Unknown version 1000' "${CLICKHOUSE_TMP}/reply")"
done

echo "-- initiator: every request about a query at formats version 1 carries it."
${CLICKHOUSE_CLIENT} --query "CREATE TABLE t (k UInt64) ENGINE = MergeTree ORDER BY k"
${CLICKHOUSE_CLIENT} --query "INSERT INTO t SELECT number FROM numbers(1000) SETTINGS enable_parallel_replicas = 0"
${CLICKHOUSE_CLIENT} --query "
    SELECT sum(k) FROM t
    SETTINGS make_distributed_plan = 1, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, enable_cascades_optimizer = 0,
        distributed_plan_fallback_to_local_execution = 0, distributed_plan_default_reader_bucket_count = 2, max_rows_to_group_by = 0,
        ast_fuzzer_runs = 0, distributed_execution_formats_version = 1, log_comment = '${CLICKHOUSE_DATABASE}_version_1'"
# The worker logs the URI of every request; its `query_id` is the distributed query id of the worker tasks. The cleanup of the query
# on the worker can still be on its way when the query returns, so the check is repeated until every request is logged.
for _ in {1..60}
do
    ${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log, text_log"
    result=$(${CLICKHOUSE_CLIENT} --query "
        WITH (
            SELECT any(splitByString('::', query_id)[1]) FROM system.query_log
            WHERE event_date >= yesterday() AND type = 'QueryFinish' AND query_id != initial_query_id
                AND initial_query_id IN (
                    SELECT query_id FROM system.query_log
                    WHERE event_date >= yesterday() AND type = 'QueryFinish' AND is_initial_query AND current_database = currentDatabase()
                        AND log_comment = '${CLICKHOUSE_DATABASE}_version_1')
        ) AS distributed_query_id
        SELECT extract(message, 'operation=([a-z_]+)') AS operation, count() > 0 AS sent, countIf(message NOT LIKE '%formats_version=1&%') AS without_version_1
        FROM system.text_log
        WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND message LIKE 'Request URI:%'
            AND position(message, distributed_query_id) > 0
        GROUP BY operation
        ORDER BY operation
        SETTINGS make_distributed_plan = 0, enable_parallel_replicas = 0
        FORMAT TSVWithNames")
    [ "$(echo "$result" | grep -c -E '^(cleanup_query|get_statuses|open_query|start_tasks)\s')" -eq 4 ] && break
    sleep 0.5
done
echo "$result"

${CLICKHOUSE_CLIENT} --query "DROP TABLE t"
