#!/usr/bin/env bash
# When the query cache is full of entries which are not stale yet, a new entry evicts the least recently used entries instead of
# not being stored. Tested with the per-user limits of the query cache and a dedicated user, so that the test neither depends on
# nor disturbs the entries of other tests (the limits of the cache as a whole are server settings, they are covered by
# `gtest_ttl_cache.cpp`).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_DATABASE}"
other_user="other_user_${CLICKHOUSE_DATABASE}"
# The tag identifies the entries of this test. With the long time-to-live, no entry becomes stale during the test.
tag="${CLICKHOUSE_DATABASE}"
settings="use_query_cache = true, query_cache_ttl = 3600, query_cache_tag = '${tag}'"

${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS ${user}, ${other_user}"
${CLICKHOUSE_CLIENT} --query "CREATE USER ${user}, ${other_user}"

# Runs query `SELECT <$1>` as the user, with the per-user limit `$2`.
function run_query()
{
    ${CLICKHOUSE_CLIENT} --user "${user}" --query "SELECT $1 FORMAT Null SETTINGS ${settings}, $2"
}

# Shows which of the queries have an entry in the query cache.
function show_entries()
{
    ${CLICKHOUSE_CLIENT} --query "
        SELECT arrayStringConcat(arraySort(groupArray(extract(query, 'SELECT ([0-9]+)'))), ' ')
        FROM system.query_cache
        WHERE tag = '${tag}'"
}

echo "-- The user may store two entries"
run_query 1 "query_cache_max_entries = 2"
run_query 2 "query_cache_max_entries = 2"
show_entries

echo "-- A third entry evicts the least recently used entry"
run_query 3 "query_cache_max_entries = 2"
show_entries

echo "-- A cache hit makes an entry the most recently used one"
run_query 2 "query_cache_max_entries = 2"
run_query 4 "query_cache_max_entries = 2"
show_entries

echo "-- A lookup by another user, who may not read the entry, does not"
${CLICKHOUSE_CLIENT} --user "${other_user}" --query "SELECT 2 FORMAT Null SETTINGS ${settings}"
run_query 5 "query_cache_max_entries = 2"
show_entries

echo "-- The limit on the size works the same way"
entry_size=$(${CLICKHOUSE_CLIENT} --query "SELECT max(result_size) FROM system.query_cache WHERE tag = '${tag}'")
run_query 6 "query_cache_max_size_in_bytes = $((2 * entry_size))"
show_entries

echo "-- An entry which is bigger than the limit is not stored, and nothing is evicted for it"
run_query 7 "query_cache_max_size_in_bytes = $((entry_size - 1))"
show_entries

echo "-- A lowered limit is applied when the next entry is stored"
run_query 8 "query_cache_max_entries = 1"
show_entries

${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR QUERY CACHE TAG '${tag}'"
${CLICKHOUSE_CLIENT} --query "DROP USER ${user}, ${other_user}"
