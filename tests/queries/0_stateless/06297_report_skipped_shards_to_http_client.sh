#!/usr/bin/env bash
# Tags: shard, no-fasttest

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A shard skipped by `skip_unavailable_shards` is reported to an HTTP client in the X-ClickHouse-Skipped-Shards
# header as `skipped/expected`. The first shard refuses connections, the second one is this server.
QUERY="SELECT count() FROM remote('127.0.0.1:1,127.0.0.1', system.one) SETTINGS skip_unavailable_shards = 1"

headers() {
    ${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}&$1" --data-binary "$2"
}

# The refused connections are logged on the server; do not let the client print them
${CLICKHOUSE_CLIENT} --send_logs_level=fatal -q "$QUERY"

# A streamed response
headers "send_progress_in_http_headers=0" "$QUERY FORMAT Null" | grep -q '^X-ClickHouse-Skipped-Shards: 1/2' && echo 'Ok' || echo 'Fail'

# A buffered response
headers "http_wait_end_of_query=1&send_progress_in_http_headers=0" "$QUERY FORMAT Null" | grep -q '^X-ClickHouse-Skipped-Shards: 1/2' && echo 'Ok' || echo 'Fail'

# A shard skipped inside the read of a remote shard: it is known here only through the profile events of that shard
headers "http_wait_end_of_query=1&send_progress_in_http_headers=0" \
    "SELECT count() FROM remote('127.0.0.1', remote('127.0.0.1:1,127.0.0.1', system.one)) SETTINGS skip_unavailable_shards = 1, prefer_localhost_replica = 0 FORMAT Null" \
    | grep -q '^X-ClickHouse-Skipped-Shards: 1/3' && echo 'Ok' || echo 'Fail'

# The read wrapped in EXECUTE AS runs under a query status of its own; the header still reports that read
headers "http_wait_end_of_query=1&send_progress_in_http_headers=0" "EXECUTE AS default $QUERY FORMAT Null" | grep -q '^X-ClickHouse-Skipped-Shards: 1/2' && echo 'Ok' || echo 'Fail'
headers "send_progress_in_http_headers=0" "EXECUTE AS default $QUERY FORMAT Null" | grep -q '^X-ClickHouse-Skipped-Shards: 1/2' && echo 'Ok' || echo 'Fail'

# A partial result is not stored in the query result cache: a second run is executed again and reports the skip too
CACHED="$QUERY, use_query_cache = 1, query_cache_system_table_handling = 'save', query_cache_tag = 'skipped_shards'"
for attempt in 1 2; do
    headers "http_wait_end_of_query=1&send_progress_in_http_headers=0" "$CACHED FORMAT Null" | grep -q '^X-ClickHouse-Skipped-Shards: 1/2' && echo 'Ok' || echo 'Fail'
done
${CLICKHOUSE_CLIENT} --send_logs_level=fatal -q "SELECT count() FROM system.query_cache WHERE tag = 'skipped_shards'" | grep -q '^0$' && echo 'Ok' || echo 'Fail'

# No shard was skipped, no header
headers "send_progress_in_http_headers=0" "SELECT count() FROM system.one FORMAT Null" | grep -qi '^X-ClickHouse-Skipped-Shards:' && echo 'Fail' || echo 'Ok'

# An error response whose headers go out when the query is already over
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&http_wait_end_of_query=1&framing_output_format=JSONEachPacketString&max_block_size=1" \
    --data-binary "SELECT throwIf(number = 2) FROM numbers(10) FORMAT JSONEachRow" \
    | grep -q '"packet":"exception"' && echo 'Ok' || echo 'Fail'
