#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the arm on workers needs the stateless worker configuration (tests/config/config.d/distributed_query.xml).

# With `make_distributed_plan`, the rows and bytes that the tasks of a query read are charged to the `read_rows` and
# `read_bytes` quotas of the user, whether the tasks run on workers or in-process: exactly what the tasks report in their
# own rows of `system.query_log`. The rows that the tasks hand each other through exchanges are not charged again.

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

query="SELECT count() FROM t WHERE k % 3 = 1"

# Runs the query with `$1` under the query id `$2` and prints whether the quota charge equals what its tasks read.
function check_charged()
{
    $CLICKHOUSE_CLIENT --query "CREATE QUOTA $quota FOR INTERVAL 1 YEAR TRACKING ONLY TO $user"
    $CLICKHOUSE_CLIENT --user "$user" --query_id "$2" --query "$query SETTINGS $1" > /dev/null
    # The client can get the result before the query and its tasks end and are logged.
    wait_for "SELECT count() = 0 FROM system.processes WHERE query_id = '$2' OR initial_query_id = '$2'"
    $CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
    # The tasks are queries of their own, `<id>::<task>`, with the query as their initial query. A dispatched task's row has
    # the worker's default database, so the tasks are found through the query's own row.
    # The log tables are read without a distributed plan: a merge of their parts during such a read fails it.
    $CLICKHOUSE_CLIENT --query "
        SELECT if(quota.1 = tasks.1 AND quota.2 = tasks.2 AND tasks.1 >= 100000,
            'charged what the tasks read', format('charged {}, the tasks read {}', toString(quota), toString(tasks)))
        FROM
        (
            SELECT
                (SELECT (read_rows, read_bytes) FROM system.quotas_usage WHERE quota_name = '$quota') AS quota,
                (SELECT (sum(read_rows), sum(read_bytes)) FROM system.query_log
                    WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND type = 'QueryFinish'
                        AND query_id LIKE '%::%' AND initial_query_id IN (
                        SELECT query_id FROM system.query_log
                        WHERE event_date >= yesterday() AND current_database = currentDatabase() AND query_id = '$2')) AS tasks
        )
        SETTINGS make_distributed_plan = 0"
    $CLICKHOUSE_CLIENT --query "DROP QUOTA $quota"
}

for arm in workers in-process
do
    echo "$arm"
    settings="$DISTRIBUTED_PLAN_SETTINGS"
    if [[ $arm == in-process ]]
    then
        settings="${settings/distributed_plan_execute_locally = 0/distributed_plan_execute_locally = 1}"
    fi

    check_charged "$settings" "${CLICKHOUSE_DATABASE}_${arm}_$RANDOM"

    for limit in "read_rows = 1000" "read_bytes = 10000"
    do
        $CLICKHOUSE_CLIENT --query "CREATE QUOTA $quota FOR INTERVAL 1 YEAR MAX $limit TO $user"
        $CLICKHOUSE_CLIENT --user "$user" --query "$query SETTINGS $settings" 2>&1 | grep -o -m1 QUOTA_EXCEEDED
        $CLICKHOUSE_CLIENT --query "DROP QUOTA $quota"
    done
done

$CLICKHOUSE_CLIENT --query "DROP USER $user; DROP TABLE t"
