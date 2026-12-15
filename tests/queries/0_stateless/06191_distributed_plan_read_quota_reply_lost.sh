#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel
# no-fasttest: the test enables a failpoint and needs the stateless worker configuration.
# no-parallel: the failpoint loses the next status reply with an ended task on the server.

# A lost status reply with an ended task is sent again, and the task's last progress with it, so the query is still charged
# to the `read_rows` and `read_bytes` quotas of the user as without a distributed plan.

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
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t TO $user;"

query="SELECT count() FROM t WHERE k % 3 = 1"

# The `read_rows` and `read_bytes` that the query is charged with `$1`; the other arguments go to the client.
function charged()
{
    local settings=$1
    shift
    $CLICKHOUSE_CLIENT --query "CREATE QUOTA $quota FOR INTERVAL 1 YEAR TRACKING ONLY TO $user"
    $CLICKHOUSE_CLIENT --user "$user" "$@" --query "$query SETTINGS $settings" > /dev/null
    $CLICKHOUSE_CLIENT --query "SELECT read_rows, read_bytes FROM system.quotas_usage WHERE quota_name = '$quota'"
    $CLICKHOUSE_CLIENT --query "DROP QUOTA $quota"
}

read -r local_rows local_bytes <<< "$(charged "${DISTRIBUTED_PLAN_SETTINGS/make_distributed_plan = 1/make_distributed_plan = 0}")"

$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT stateless_worker_status_reply_lost"
read -r rows bytes <<< "$(charged "$DISTRIBUTED_PLAN_SETTINGS" --query_id "$query_id")"
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT stateless_worker_status_reply_lost"

$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS text_log"
echo "reply lost: $($CLICKHOUSE_CLIENT --query "
    SELECT count() > 0 FROM $TEXT_LOG AND query_id = '$query_id' AND message LIKE 'Polling query % retrying%'")"

if (( rows == local_rows && bytes * 10 >= local_bytes * 9 && bytes * 10 <= local_bytes * 11 ))
then
    echo "charged as without a distributed plan"
else
    echo "charged $rows $bytes, without a distributed plan $local_rows $local_bytes"
fi

$CLICKHOUSE_CLIENT --query "DROP USER $user"
