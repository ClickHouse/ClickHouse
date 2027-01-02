#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the remote distributed plan needs the stateless worker configuration.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The background work of `BACKUP ... ASYNC` / `RESTORE ... ASYNC` evaluates the subquery in `PARTITION` after the
# request has ended, so it must not call the callbacks of the request's handler: the progress callback of the HTTP
# handler (from a distributed plan, with remote or local tasks) and the interactive cancel callback of the TCP handler.

$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE IF EXISTS t;
    CREATE TABLE t (x UInt64) ENGINE = MergeTree PARTITION BY x ORDER BY x;
    INSERT INTO t VALUES (0), (1), (2), (3);
"

backup_dest="Disk('backups', '${CLICKHOUSE_DATABASE}_06137')"
$CLICKHOUSE_CLIENT -q "BACKUP TABLE t TO $backup_dest FORMAT Null"

partition="PARTITION tuple((SELECT toUInt64(count() % 4) FROM numbers(10000000)))"
id_prefix="${CLICKHOUSE_DATABASE}_06137"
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

# Native protocol: the DPsize join order optimizer of the subquery polls the interactive cancel callback of the TCP handler,
# once every 4096 searched plans; this chain needs the transitive predicates for that many.
join="SELECT toUInt64(count() % 4) FROM numbers(2) AS t1, numbers(2) AS t2, numbers(2) AS t3, numbers(2) AS t4, numbers(2) AS t5,
    numbers(2) AS t6, numbers(2) AS t7, numbers(2) AS t8, numbers(2) AS t9
    WHERE t1.number = t2.number AND t2.number = t3.number AND t3.number = t4.number AND t4.number = t5.number
    AND t5.number = t6.number AND t6.number = t7.number AND t7.number = t8.number AND t8.number = t9.number"
join_settings="query_plan_optimize_join_order_algorithm = 'dpsize,greedy', query_plan_optimize_join_order_limit = 64, enable_join_transitive_predicates = 1"

for i in {1..3}
do
    $CLICKHOUSE_CLIENT -q "
        BACKUP TABLE t PARTITION tuple(($join)) TO Null
        SETTINGS id = '${id_prefix}_native_backup_$i', $join_settings ASYNC FORMAT Null"

    $CLICKHOUSE_CLIENT -q "
        RESTORE TABLE t AS t_restored_native_$i PARTITION tuple(($join)) FROM $backup_dest
        SETTINGS id = '${id_prefix}_native_restore_$i', $join_settings ASYNC FORMAT Null"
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

for name in t t_restored_{0,1}_{1..3} t_restored_native_{1..3}
do
    $CLICKHOUSE_CLIENT -q "DROP TABLE $name"
done
