#!/usr/bin/env bash
# Tags: no-parallel
# Tag no-parallel: other tests clear the query cache

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A result built after `skip_unavailable_shards` skipped a shard is not stored in the query result cache:
# the next query runs the read again instead of getting the partial result from the cache.
# The first shard refuses connections, the second one is this server.
CACHE="use_query_cache = 1, query_cache_system_table_handling = 'save'"
# The tag is unique per run: random settings change the cache key, and entries of an earlier run must not count
TAG="${CLICKHOUSE_TEST_UNIQUE_NAME}"

hits_and_misses() { ${CLICKHOUSE_CLIENT} --send_logs_level=fatal --print-profile-events --profile-events-delay-ms=-1 -q "$1" 2>&1 | grep -oE 'QueryCache(Hits|Misses): [0-9]+'; }
entries() { ${CLICKHOUSE_CLIENT} --send_logs_level=fatal -q "SELECT count() FROM system.query_cache WHERE tag = '$1'"; }

# The query itself
QUERY="SELECT count() FROM remote('127.0.0.1:${CLICKHOUSE_PORT_TCP},127.0.0.1:1', system, one) SETTINGS skip_unavailable_shards = 1, $CACHE, query_cache_tag = '${TAG}_query'"
${CLICKHOUSE_CLIENT} --send_logs_level=fatal -q "$QUERY"
hits_and_misses "$QUERY"
entries "${TAG}_query"

# A subquery cached on its own
SUBQUERY="SELECT count() FROM system.one WHERE dummy IN (SELECT dummy FROM remote('127.0.0.1:${CLICKHOUSE_PORT_TCP},127.0.0.1:1', system, one) SETTINGS skip_unavailable_shards = 1, $CACHE, query_cache_tag = '${TAG}_subquery')"
${CLICKHOUSE_CLIENT} --send_logs_level=fatal -q "$SUBQUERY"
hits_and_misses "$SUBQUERY"
entries "${TAG}_subquery"

# A `*Cluster` table function skips shards on its own, without the profile event
mkdir -p "${USER_FILES_PATH}"/"${CLICKHOUSE_TEST_UNIQUE_NAME}"
echo 1 > "${USER_FILES_PATH}"/"${CLICKHOUSE_TEST_UNIQUE_NAME}"/skipped_shards.csv
CLUSTER="SELECT count() FROM fileCluster('test_unavailable_shard', '${CLICKHOUSE_TEST_UNIQUE_NAME}/skipped_shards.csv', 'CSV', 'n UInt8') SETTINGS $CACHE, query_cache_tag = '${TAG}_cluster'"
${CLICKHOUSE_CLIENT} --send_logs_level=fatal -q "$CLUSTER"
hits_and_misses "$CLUSTER"
entries "${TAG}_cluster"
rm -r "${USER_FILES_PATH}"/"${CLICKHOUSE_TEST_UNIQUE_NAME}"

# Without a skipped shard the result is cached, and the second query is a hit
CONTROL="SELECT count() FROM system.one SETTINGS $CACHE, query_cache_tag = '${TAG}_control'"
${CLICKHOUSE_CLIENT} --send_logs_level=fatal -q "$CONTROL"
hits_and_misses "$CONTROL"
entries "${TAG}_control"
