#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the remote distributed plan needs the stateless worker configuration.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The background work of `BACKUP ... ASYNC` / `RESTORE ... ASYNC` runs on the thread group of the HTTP request and
# evaluates the subquery in `PARTITION` after the request has ended. The distributed plan of that subquery, with remote
# or local tasks, must run as a part of the backup or restore, not of the request: the progress callback of the request
# refers to the stack of the HTTP handler.

$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE IF EXISTS t;
    CREATE TABLE t (x UInt64) ENGINE = MergeTree PARTITION BY x ORDER BY x;
    INSERT INTO t VALUES (0), (1), (2), (3);
"

backup_dest="Disk('backups', '${CLICKHOUSE_DATABASE}_06188')"
$CLICKHOUSE_CLIENT -q "BACKUP TABLE t TO $backup_dest FORMAT Null"

partition="PARTITION tuple((SELECT toUInt64(count() % 4) FROM numbers(10000000)))"
id_prefix="${CLICKHOUSE_DATABASE}_06188"
dp="make_distributed_plan=1&distributed_plan_fallback_to_local_execution=1&enable_parallel_replicas=0&max_rows_to_group_by=0&send_progress_in_http_headers=1&http_headers_progress_interval_ms=0"

for locally in 0 1
do
    for i in {1..3}
    do
        ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&${dp}&distributed_plan_execute_locally=${locally}&query_id=${id_prefix}_backup_${locally}_$i" \
            -d "BACKUP TABLE t $partition TO Null SETTINGS id = '${id_prefix}_backup_${locally}_$i' ASYNC FORMAT Null"

        ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&${dp}&distributed_plan_execute_locally=${locally}&query_id=${id_prefix}_restore_${locally}_$i" \
            -d "RESTORE TABLE t AS t_restored_${locally}_$i $partition FROM $backup_dest SETTINGS id = '${id_prefix}_restore_${locally}_$i' ASYNC FORMAT Null"
    done
done

for _ in {1..600}
do
    in_progress=$($CLICKHOUSE_CLIENT -q "
        SELECT count() FROM system.backups
        WHERE startsWith(id, '${id_prefix}_') AND status IN ('CREATING_BACKUP', 'RESTORING')")
    [ "$in_progress" = "0" ] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "
    SELECT replaceRegexpOne(substring(id, length('${id_prefix}_') + 1), '_[0-9]+$', '') AS kind, status, count(), any(error)
    FROM system.backups
    WHERE startsWith(id, '${id_prefix}_')
    GROUP BY kind, status
    ORDER BY kind, status"

# The subqueries ran as distributed plans: their tasks are logged with the request's query id as `initial_query_id`.
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT -q "
    SELECT replaceRegexpOne(substring(initial_query_id, length('${id_prefix}_') + 1), '_[0-9]+$', '') AS kind, uniqExact(initial_query_id)
    FROM system.query_log
    WHERE event_date >= yesterday() AND startsWith(initial_query_id, '${id_prefix}_') AND query_id LIKE '%::%' AND type = 'QueryFinish'
    GROUP BY kind
    ORDER BY kind"

$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND startsWith(name, 't_restored_')"

$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE t;
    DROP TABLE t_restored_0_1; DROP TABLE t_restored_0_2; DROP TABLE t_restored_0_3;
    DROP TABLE t_restored_1_1; DROP TABLE t_restored_1_2; DROP TABLE t_restored_1_3;
"
