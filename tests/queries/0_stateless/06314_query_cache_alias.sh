#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

first="cache_first_${CLICKHOUSE_DATABASE}"
second="cache_second_${CLICKHOUSE_DATABASE}"
table="${CLICKHOUSE_DATABASE}.cache_alias"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --multiquery -q "DROP TABLE IF EXISTS $table; DROP USER IF EXISTS $first, $second;"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} --multiquery -q "
    CREATE USER $first, $second;
    CREATE TABLE $table
    (
        n UInt8,
        owner ALIAS currentUser(),
        allowed ALIAS if(currentUser() = '$first', 1, 0),
        tier ALIAS multiIf(currentUser() = '$first', 1, currentUser() = '$second', 2, 0)
    ) ENGINE = Memory;
    INSERT INTO $table VALUES (42);
    GRANT SELECT ON $table TO $first, $second;
    SELECT n FROM $table SETTINGS use_query_cache = 1, query_cache_nondeterministic_function_handling = 'throw';
"

if output=$(${CLICKHOUSE_CLIENT} -q "SELECT owner FROM $table SETTINGS use_query_cache = 1, query_cache_nondeterministic_function_handling = 'throw'" 2>&1); then
    echo "Unexpectedly cached a non-deterministic alias"
    exit 1
fi
grep -o 'QUERY_CACHE_USED_WITH_NONDETERMINISTIC_FUNCTIONS' <<< "$output" | sort -u

for user in "$first" "$second"; do
    ${CLICKHOUSE_CLIENT} --user "$user" --multiquery -q "
        SET use_query_cache = 1, query_cache_nondeterministic_function_handling = 'save',
            query_cache_share_between_users = 1, query_cache_min_query_runs = 0, query_cache_min_query_duration = 0;
        SELECT owner = '$first' FROM $table;
        SELECT allowed FROM $table;
        SELECT tier FROM $table;
        SELECT flag FROM (SELECT allowed AS flag FROM $table) SETTINGS query_cache_for_subqueries = 1;
    "
done
