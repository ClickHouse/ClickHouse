#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the arm on workers needs the stateless worker configuration (tests/config/config.d/distributed_query.xml).

# With `make_distributed_plan`, the rows and bytes that the tasks of a query read are charged to the `read_rows` and
# `read_bytes` quotas of the user, whether the tasks run on workers or in-process. The rows that the tasks hand each other
# through exchanges are not charged again.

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

for arm in workers in-process
do
    echo "$arm"
    settings="$DISTRIBUTED_PLAN_SETTINGS"
    if [[ $arm == in-process ]]
    then
        settings="${settings/distributed_plan_execute_locally = 0/distributed_plan_execute_locally = 1}"
    fi

    $CLICKHOUSE_CLIENT --query "CREATE QUOTA $quota FOR INTERVAL 1 YEAR TRACKING ONLY TO $user"
    $CLICKHOUSE_CLIENT --user "$user" --query "$query SETTINGS $settings"
    $CLICKHOUSE_CLIENT --query "
        SELECT read_rows, read_bytes
        FROM system.quotas_usage WHERE quota_name = '$quota'"
    $CLICKHOUSE_CLIENT --query "DROP QUOTA $quota"

    for limit in "read_rows = 1000" "read_bytes = 10000"
    do
        $CLICKHOUSE_CLIENT --query "CREATE QUOTA $quota FOR INTERVAL 1 YEAR MAX $limit TO $user"
        $CLICKHOUSE_CLIENT --user "$user" --query "$query SETTINGS $settings" 2>&1 | grep -o -m1 QUOTA_EXCEEDED
        $CLICKHOUSE_CLIENT --query "DROP QUOTA $quota"
    done
done

$CLICKHOUSE_CLIENT --query "DROP USER $user"
