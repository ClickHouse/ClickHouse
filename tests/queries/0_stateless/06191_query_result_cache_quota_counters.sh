#!/usr/bin/env bash
# A result read from the query result cache is charged against the predefined quota counters (`queries`,
# `query_selects`, `result_rows`, `result_bytes`) like the same query executed without the cache: once the
# quota is exhausted, a cache hit is rejected as well.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Quotas and users are server-global entities, so scope the names to this test's database.
U="user_06191_${CLICKHOUSE_DATABASE}"
Q="quota_06191_${CLICKHOUSE_DATABASE}"
U2="user2_06191_${CLICKHOUSE_DATABASE}"
Q2="quota2_06191_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q}"
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q2}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U2}"
    ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS t_06191"
}
cleanup

${CLICKHOUSE_CLIENT} -q "CREATE USER ${U}"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${U2}"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE t_06191 (id UInt64, s String) ENGINE = MergeTree ORDER BY id"
${CLICKHOUSE_CLIENT} -q "INSERT INTO t_06191 VALUES (1, 'a'), (2, 'b')"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_06191 TO ${U}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_06191 TO ${U2}"

# No parallel replicas for the reads of the quota users: each replica that reads charges the quota of its own query.
CACHED_QUERY="SELECT id, s FROM ${CLICKHOUSE_DATABASE}.t_06191 ORDER BY id SETTINGS use_query_cache = 1, query_cache_min_query_duration = 0, query_cache_min_query_runs = 0, query_cache_ttl = 3600, enable_parallel_replicas = 0"

echo "-- queries"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q} FOR INTERVAL 100 year MAX queries = 2 TO ${U}"
usage()
{
    ${CLICKHOUSE_CLIENT} -q "SELECT queries, query_selects, result_rows FROM system.quotas_usage WHERE quota_name = '${Q}'"
}
# Populates the cache.
${CLICKHOUSE_CLIENT} --user "${U}" -q "${CACHED_QUERY}"
usage
# Reads the result from the cache and is charged like the first run.
${CLICKHOUSE_CLIENT} --user "${U}" -q "${CACHED_QUERY}"
usage
# The quota is exhausted, so a cache hit is rejected.
${CLICKHOUSE_CLIENT} --user "${U}" -q "${CACHED_QUERY}" 2>&1 | grep -o -m1 "QUOTA_EXCEEDED"

echo "-- result_bytes"
# Populates the cache of the second user (the entries are not shared between users) before its quota exists.
${CLICKHOUSE_CLIENT} --user "${U2}" -q "${CACHED_QUERY} FORMAT Null"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q2} FOR INTERVAL 100 year MAX result_bytes = 1 TO ${U2}"
# The result of a cache hit is charged and exceeds the quota.
${CLICKHOUSE_CLIENT} --user "${U2}" -q "${CACHED_QUERY}" 2>&1 | grep -o -m1 "QUOTA_EXCEEDED"
${CLICKHOUSE_CLIENT} -q "SELECT result_bytes > 1 FROM system.quotas_usage WHERE quota_name = '${Q2}'"

${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} -q "SELECT query_cache_usage, count() FROM system.query_log WHERE event_date >= yesterday() AND current_database = currentDatabase() AND user = '${U}' AND type = 'QueryFinish' AND query LIKE '%use_query_cache%' GROUP BY ALL ORDER BY ALL"

cleanup
