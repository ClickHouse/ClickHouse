#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel
# no-fasttest: the test enables a failpoint and needs the stateless worker configuration.
# no-parallel: the failpoint loses the next status reply with an ended task on the server.

# A lost status reply with an ended task is sent again, and the task's last progress with it, so the query is still charged
# to the `read_rows` and `read_bytes` quotas of the user exactly what its tasks report in their own rows of `system.query_log`.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh
# shellcheck source=./distributed_plan.lib
. "$CURDIR"/distributed_plan.lib

user="u_${CLICKHOUSE_DATABASE}"
quota="q_${CLICKHOUSE_DATABASE}"
query_id="${CLICKHOUSE_DATABASE}_reply_lost_$RANDOM"

$CLICKHOUSE_CLIENT --query "
    DROP USER IF EXISTS $user;
    DROP QUOTA IF EXISTS $quota;
    CREATE TABLE t (k UInt64) ENGINE = MergeTree ORDER BY k;
    INSERT INTO t SELECT number FROM numbers(100000);
    CREATE USER $user;
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t TO $user;
    CREATE QUOTA $quota FOR INTERVAL 1 YEAR TRACKING ONLY TO $user;"

$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT stateless_worker_status_reply_lost"
$CLICKHOUSE_CLIENT --user "$user" --query_id "$query_id" --query "SELECT count() FROM t WHERE k % 3 = 1 SETTINGS $DISTRIBUTED_PLAN_SETTINGS" > /dev/null
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT stateless_worker_status_reply_lost"
# The client can get the result before the query and its tasks end and are logged.
wait_for "SELECT count() = 0 FROM system.processes WHERE query_id = '$query_id' OR initial_query_id = '$query_id'"

$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log, text_log"
echo "reply lost: $($CLICKHOUSE_CLIENT --query "
    SELECT count() > 0 FROM $TEXT_LOG AND query_id = '$query_id' AND message LIKE 'Polling query % retrying%' SETTINGS make_distributed_plan = 0")"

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
                        WHERE event_date >= yesterday() AND current_database = currentDatabase() AND query_id = '$query_id')) AS tasks
    )
    SETTINGS make_distributed_plan = 0"

$CLICKHOUSE_CLIENT --query "DROP QUOTA $quota; DROP USER $user; DROP TABLE t"
