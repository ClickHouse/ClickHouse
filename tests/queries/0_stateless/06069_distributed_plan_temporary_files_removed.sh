#!/usr/bin/env bash
# The temporary files of a distributed query with persisted exchanges are removed in a background thread after the query
# finishes, so the test waits for the log message of the removal. The thread name of the message shows that the query
# did not remove the files itself.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY tuple();
    INSERT INTO t SELECT number % 10, number FROM numbers(1000);
"

query_id="${CLICKHOUSE_DATABASE}_temporary_files_removed"
$CLICKHOUSE_CLIENT --query_id "$query_id" -q "
    SELECT k, sum(v) FROM t GROUP BY k ORDER BY k
    SETTINGS enable_analyzer = 1, make_distributed_plan = 1, distributed_plan_force_exchange_kind = 'Persisted',
        distributed_plan_execute_locally = 0, max_rows_to_group_by = 0, enable_parallel_replicas = 0
"

# Each task of the query has the id `<unique query id>::<task id>`, and the temporary files are at a path with the
# unique query id. The task rows carry the database of the worker, so only the row of the initial query is filtered by
# the database.
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
unique_query_id=$($CLICKHOUSE_CLIENT -q "
    SELECT any(splitByString('::', query_id)[1]) FROM system.query_log
    WHERE event_date >= yesterday() AND event_time >= now() - 600 AND query_id LIKE '%::%'
        AND initial_query_id IN (
            SELECT query_id FROM system.query_log
            WHERE event_date >= yesterday() AND event_time >= now() - 600 AND is_initial_query
                AND current_database = currentDatabase() AND query_id = '$query_id')
    SETTINGS enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0
")
if [ -z "$unique_query_id" ]; then
    echo "No tasks of the distributed query"
fi

removed=0
for _ in {1..60}; do
    $CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS text_log"
    removed=$($CLICKHOUSE_CLIENT -q "
        SELECT count() > 0 FROM system.text_log
        WHERE event_date >= yesterday() AND event_time >= now() - 600 AND logger_name = 'DistributedQueryTemporaryFilesRemover'
            AND thread_name = 'DistTmpRemover' AND message LIKE 'Removed % temporary files at paths %$unique_query_id%'
        SETTINGS enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0
    ")
    [ "$removed" = 1 ] && break
    sleep 0.5
done
echo "Temporary files removed: $removed"

$CLICKHOUSE_CLIENT -q "DROP TABLE t"
