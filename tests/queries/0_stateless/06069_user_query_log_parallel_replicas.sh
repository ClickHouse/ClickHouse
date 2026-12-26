#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `system.user_query_log` reads `system.query_log` by an internal query with full access. Parallel replicas without
# a query plan would send the text of this query to the other replicas, and the full access does not travel with the text:
# a replica of a cluster with a `secret` runs the query as the initial user, who has no access to `system.query_log`.
# So the internal query is not distributed this way.

user="user_06069_${CLICKHOUSE_DATABASE}"
query_id="06069_query_${CLICKHOUSE_DATABASE}"
read_query_id="06069_read_${CLICKHOUSE_DATABASE}"
plan_read_query_id="06069_plan_read_${CLICKHOUSE_DATABASE}"
ckey_read_query_id="06069_ckey_read_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS ${user}"
}
trap cleanup EXIT

cleanup

${CLICKHOUSE_CLIENT} --query "CREATE USER ${user} IDENTIFIED WITH no_password"
${CLICKHOUSE_CLIENT} --user "${user}" --query "SELECT 6069 FORMAT Null" --query_id "${query_id}"
${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"

# `automatic_parallel_replicas_mode` is pinned, so that the cost model does not decide against parallel replicas.
read_user_query_log()
{
    local read_query_id=$1
    local settings=$2
    ${CLICKHOUSE_CLIENT} --user "${user}" --query_id "${read_query_id}" --query "
        SELECT count()
        FROM system.user_query_log
        WHERE event_date >= yesterday() AND current_database = currentDatabase() AND query_id = '${query_id}' AND type = 'QueryFinish'
        SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3, parallel_replicas_for_non_replicated_merge_tree = 1,
            cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', automatic_parallel_replicas_mode = 0,
            ${settings}"
}

read_user_query_log "${read_query_id}" "parallel_replicas_plan_based = 0"
# A plan-based read is distributed: the replicas execute the plan built with the full access of the internal query.
# Without a local plan the initiator reads nothing itself, so the replicas always receive a query.
read_user_query_log "${plan_read_query_id}" "parallel_replicas_plan_based = 1, parallel_replicas_local_plan = 0"
# Parallel replicas with a custom key send the text of the query even with a plan, so it is not distributed either.
read_user_query_log "${ckey_read_query_id}" "parallel_replicas_plan_based = 1, parallel_replicas_mode = 'custom_key_sampling', parallel_replicas_custom_key = 'cityHash64(query_id)'"

${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"

# The queries received by the replicas, per read. They are found by the identifier of the initial query, which contains
# the name of the test database: a query on a replica does not have the current database of the initial one.
${CLICKHOUSE_CLIENT} --query "
    SELECT countIf(initial_query_id = '${read_query_id}'), countIf(initial_query_id = '${plan_read_query_id}') > 0,
        countIf(initial_query_id = '${ckey_read_query_id}')
    FROM system.query_log
    WHERE event_date >= yesterday() AND initial_query_id IN ('${read_query_id}', '${plan_read_query_id}', '${ckey_read_query_id}')
        AND NOT is_initial_query"
