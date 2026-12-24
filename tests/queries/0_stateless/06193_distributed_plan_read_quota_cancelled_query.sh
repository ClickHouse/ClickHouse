#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the arm on workers needs the stateless worker configuration (tests/config/config.d/distributed_query.xml).

# A distributed query that the client cancels while its tasks read is still charged what they read to the `read_rows` and
# `read_bytes` quotas of the user and in its own row of `system.query_log`, as a query without a distributed plan is.
# In-process tasks are joined at the cancellation, so the query is charged exactly what they read. A task on a worker
# that has not ended within the wait of the cancellation reads on after the query ended, so the charge is a bound there.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh
# shellcheck source=./distributed_plan.lib
. "$CURDIR"/distributed_plan.lib

user="u_${CLICKHOUSE_DATABASE}"
quota="q_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --query "
    DROP USER IF EXISTS $user;
    DROP QUOTA IF EXISTS $quota;
    CREATE TABLE t (k UInt64) ENGINE = MergeTree ORDER BY k;
    INSERT INTO t SELECT number FROM numbers(100000);
    CREATE USER $user;
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t TO $user;"

# Each reader reads a block of 1000 rows in 0.1 s, so the query reads for far longer than the test waits, and a task stops
# soon after it is cancelled.
query="SELECT count() FROM t WHERE sleepEachRow(0.0001) = 0"

# With a persisted exchange the source that drives the plan waits for the readers inside one call, so no read progress
# reaches the query before the cancellation.
for arm in workers in-process
do
    echo "$arm"
    settings="$DISTRIBUTED_PLAN_SETTINGS, $SLOW_READER_SETTINGS, distributed_plan_force_exchange_kind = 'Persisted'"
    if [[ $arm == in-process ]]
    then
        settings="${settings/distributed_plan_execute_locally = 0/distributed_plan_execute_locally = 1}"
    fi
    query_id="${CLICKHOUSE_DATABASE}_${arm}_$RANDOM"

    $CLICKHOUSE_CLIENT --query "CREATE QUOTA $quota FOR INTERVAL 1 YEAR TRACKING ONLY TO $user"
    $CLICKHOUSE_CLIENT --user "$user" --query_id "$query_id" --query "$query SETTINGS $settings" > /dev/null 2>&1 &
    query_pid=$!
    # Cancel the query once its readers have read something.
    wait_for "SELECT count() > 0 FROM system.processes WHERE initial_query_id = '$query_id' AND query_id LIKE '%::%' AND read_rows > 0"
    # The client sends `Cancel` on SIGINT: the query stops without an exception.
    kill -INT "$query_pid"
    wait "$query_pid"
    wait_for "SELECT count() = 0 FROM system.processes WHERE initial_query_id = '$query_id'"
    if [[ $arm == in-process ]]
    then
        charged="quota.1 > 0 AND quota.1 = tasks.1 AND quota.2 = tasks.2"
    else
        charged="quota.1 > 0 AND quota.1 <= tasks.1 AND quota.2 <= tasks.2"
    fi

    $CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
    # The tasks are queries of their own, `<id>::<task>`, with the query as their initial query. A dispatched task's row has
    # the worker's default database, so the tasks are found through the query's own row.
    # The log tables are read without a distributed plan: a merge of their parts during such a read fails it.
    $CLICKHOUSE_CLIENT --query "
        SELECT if($charged AND initiator.2 = quota.1,
            'charged what the tasks read', format('charged {}, the query reports {}, the tasks read {}',
                toString(quota), toString(initiator.2), toString(tasks)))
        FROM
        (
            SELECT
                (SELECT (read_rows, read_bytes) FROM system.quotas_usage WHERE quota_name = '$quota') AS quota,
                (SELECT (query_id, read_rows) FROM system.query_log
                    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND query_id = '$query_id'
                        AND type = 'ExceptionWhileProcessing') AS initiator,
                (SELECT (sum(read_rows), sum(read_bytes)) FROM system.query_log
                    WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE
                        AND type IN ('QueryFinish', 'ExceptionWhileProcessing') AND query_id LIKE '%::%'
                        AND initial_query_id = initiator.1) AS tasks
        )
        SETTINGS make_distributed_plan = 0"
    $CLICKHOUSE_CLIENT --query "DROP QUOTA $quota"
done

$CLICKHOUSE_CLIENT --query "DROP USER $user; DROP TABLE t"
