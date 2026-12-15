#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the arm on workers needs the stateless worker configuration (tests/config/config.d/distributed_query.xml).

# With `make_distributed_plan`, the rows and bytes that the tasks of a query read are charged to the `read_rows` and
# `read_bytes` quotas of the user, whether the tasks run on workers or in-process, as the same query is charged without a
# distributed plan. The rows that the tasks hand each other through exchanges are not charged again.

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

# The `read_rows` and `read_bytes` that the query is charged with `$1`. The bytes depend on how the table is stored and
# on the ranges each reader reads, so they are compared with the query without a distributed plan, within 10%.
function charged()
{
    $CLICKHOUSE_CLIENT --query "CREATE QUOTA $quota FOR INTERVAL 1 YEAR TRACKING ONLY TO $user"
    $CLICKHOUSE_CLIENT --user "$user" --query "$query SETTINGS $1" > /dev/null
    $CLICKHOUSE_CLIENT --query "SELECT read_rows, read_bytes FROM system.quotas_usage WHERE quota_name = '$quota'"
    $CLICKHOUSE_CLIENT --query "DROP QUOTA $quota"
}

local_settings="${DISTRIBUTED_PLAN_SETTINGS/make_distributed_plan = 1/make_distributed_plan = 0}"
local_charged=$(charged "$local_settings")
echo "without a distributed plan: ${local_charged%%[[:space:]]*} rows"

for arm in workers in-process
do
    echo "$arm"
    settings="$DISTRIBUTED_PLAN_SETTINGS"
    if [[ $arm == in-process ]]
    then
        settings="${settings/distributed_plan_execute_locally = 0/distributed_plan_execute_locally = 1}"
    fi

    arm_charged=$(charged "$settings")
    read -r rows bytes <<< "$arm_charged"
    read -r local_rows local_bytes <<< "$local_charged"
    if (( rows == local_rows && bytes * 10 >= local_bytes * 9 && bytes * 10 <= local_bytes * 11 ))
    then
        echo "charged as without a distributed plan"
    else
        echo "charged $arm_charged, without a distributed plan $local_charged"
    fi

    for limit in "read_rows = 1000" "read_bytes = 10000"
    do
        $CLICKHOUSE_CLIENT --query "CREATE QUOTA $quota FOR INTERVAL 1 YEAR MAX $limit TO $user"
        $CLICKHOUSE_CLIENT --user "$user" --query "$query SETTINGS $settings" 2>&1 | grep -o -m1 QUOTA_EXCEEDED
        $CLICKHOUSE_CLIENT --query "DROP QUOTA $quota"
    done
done

$CLICKHOUSE_CLIENT --query "DROP USER $user"
