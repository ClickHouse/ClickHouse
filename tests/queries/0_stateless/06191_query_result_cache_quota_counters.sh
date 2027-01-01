#!/usr/bin/env bash
# A result read from the query result cache is charged against the predefined quota counters (`queries`,
# `query_selects`, `result_rows`, `result_bytes`) like the same query executed without the cache: once the
# quota is exhausted, a cache hit is rejected as well. A hit reads no tables, so it is not charged `read_rows`,
# but it is rejected once `read_rows` is exhausted.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Quotas and users are server-global entities, so scope the names to this test's database.
U="user_06191_${CLICKHOUSE_DATABASE}"
Q="quota_06191_${CLICKHOUSE_DATABASE}"
U2="user2_06191_${CLICKHOUSE_DATABASE}"
Q2="quota2_06191_${CLICKHOUSE_DATABASE}"
U3="user3_06191_${CLICKHOUSE_DATABASE}"
Q3="quota3_06191_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q}"
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q2}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U}"
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q3}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U2}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U3}"
    ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS t_06191"
}
cleanup

${CLICKHOUSE_CLIENT} -q "CREATE USER ${U}"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${U2}"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${U3}"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE t_06191 (id UInt64, s String) ENGINE = MergeTree ORDER BY id"
${CLICKHOUSE_CLIENT} -q "INSERT INTO t_06191 VALUES (1, 'a'), (2, 'b')"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_06191 TO ${U}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_06191 TO ${U2}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_06191 TO ${U3}"

# No parallel replicas for the reads of the quota users: each replica that reads charges the quota of its own query.
CACHE_SETTINGS="SETTINGS use_query_cache = 1, query_cache_min_query_duration = 0, query_cache_min_query_runs = 0, query_cache_ttl = 3600, enable_parallel_replicas = 0"
# The cache keys do not include the user (an entry of another user is only not readable), so each user caches a query of its
# own: otherwise the insert into the cache would be skipped because of the entry of the previous user.
CACHED_QUERY="SELECT id, s FROM ${CLICKHOUSE_DATABASE}.t_06191 ORDER BY id ${CACHE_SETTINGS}"
CACHED_QUERY2="SELECT id, s, 2 FROM ${CLICKHOUSE_DATABASE}.t_06191 ORDER BY id ${CACHE_SETTINGS}"
CACHED_QUERY3="SELECT id, s, 3 FROM ${CLICKHOUSE_DATABASE}.t_06191 ORDER BY id ${CACHE_SETTINGS}"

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
# Populates the cache of the second user before its quota exists.
${CLICKHOUSE_CLIENT} --user "${U2}" -q "${CACHED_QUERY2} FORMAT Null"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q2} FOR INTERVAL 100 year MAX result_bytes = 1 TO ${U2}"
# The result of a cache hit is charged and exceeds the quota.
${CLICKHOUSE_CLIENT} --user "${U2}" -q "${CACHED_QUERY2}" 2>&1 | grep -o -m1 "QUOTA_EXCEEDED"
${CLICKHOUSE_CLIENT} -q "SELECT result_bytes > 1 FROM system.quotas_usage WHERE quota_name = '${Q2}'"

echo "-- read_rows"
# Populates the cache of the third user before its quota exists.
${CLICKHOUSE_CLIENT} --user "${U3}" -q "${CACHED_QUERY3} FORMAT Null"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q3} FOR INTERVAL 100 year MAX read_rows = 1 TO ${U3}"
# A query executed without the cache exhausts `read_rows`.
${CLICKHOUSE_CLIENT} --user "${U3}" -q "SELECT id FROM ${CLICKHOUSE_DATABASE}.t_06191 SETTINGS enable_parallel_replicas = 0" 2>&1 | grep -o -m1 "QUOTA_EXCEEDED"
# A cache hit is rejected as well.
${CLICKHOUSE_CLIENT} --user "${U3}" -q "${CACHED_QUERY3}" 2>&1 | grep -o -m1 "QUOTA_EXCEEDED"
# Without the quota, the same query is a cache hit, so the rejected query would have been one too.
${CLICKHOUSE_CLIENT} -q "DROP QUOTA ${Q3}"
${CLICKHOUSE_CLIENT} --user "${U3}" -q "${CACHED_QUERY3}"

${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} -q "SELECT query_cache_usage, count() FROM system.query_log WHERE event_date >= yesterday() AND current_database = currentDatabase() AND user = '${U}' AND type = 'QueryFinish' AND query LIKE '%use_query_cache%' GROUP BY ALL ORDER BY ALL"
# The query of the second user rejected by `result_bytes` was served from the cache.
${CLICKHOUSE_CLIENT} -q "SELECT 'U2', type, ProfileEvents['QueryCacheHits'] FROM system.query_log WHERE event_date >= yesterday() AND current_database = currentDatabase() AND user = '${U2}' AND type != 'QueryStart' AND query LIKE '%use_query_cache%' ORDER BY event_time_microseconds"
${CLICKHOUSE_CLIENT} -q "SELECT 'U3', query_cache_usage FROM system.query_log WHERE event_date >= yesterday() AND current_database = currentDatabase() AND user = '${U3}' AND type = 'QueryFinish' AND query LIKE '%use_query_cache%' ORDER BY event_time_microseconds"

cleanup
