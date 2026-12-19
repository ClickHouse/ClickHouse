#!/usr/bin/env bash
# Asynchronous inserts with different quota keys are not coalesced into one flush when a materialized view of the
# table writes to a `Distributed` table, directly or through other views: the flush sends the quota key to the remote
# servers, which charge their own quotas by it, so it must be the same for all the inserts of the flush.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE mid (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE dst (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE dst_dist (x UInt64) ENGINE = Distributed(test_shard_localhost, currentDatabase(), dst);
    CREATE MATERIALIZED VIEW mv_mid TO mid AS SELECT x FROM src;
    CREATE MATERIALIZED VIEW mv_dst TO dst_dist AS SELECT x FROM mid;"

# The inserts stay in the queue until the flush is forced: the timeout is long and not adaptive.
URL="${CLICKHOUSE_URL}&async_insert=1&wait_for_async_insert=0&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_min_ms=600000&async_insert_busy_timeout_max_ms=600000"

Q_ID="06186_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CURL} -sS "${URL}&quota_key=a&query_id=${Q_ID}_a&query=INSERT+INTO+src+FORMAT+JSONEachRow" -d '{"x":1}'
${CLICKHOUSE_CURL} -sS "${URL}&quota_key=b&query_id=${Q_ID}_b&query=INSERT+INTO+src+FORMAT+JSONEachRow" -d '{"x":2}'

${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE src"
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH DISTRIBUTED dst_dist"
# With `prefer_localhost_replica = 0`, the rows reach `dst` by a remote insert, which is asynchronous itself (with the
# settings above) when `async_insert` is enabled by the server profile.
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE dst"
${CLICKHOUSE_CLIENT} -q "SELECT 'rows:', count(), sum(x) FROM dst"

# Wait until both inserts are in the log.
for _ in $(seq 1 60)
do
    ${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS asynchronous_insert_log"
    logged=$(${CLICKHOUSE_CLIENT} -q "
        SELECT count() FROM system.asynchronous_insert_log
        WHERE event_date >= yesterday() AND query_id IN ('${Q_ID}_a', '${Q_ID}_b') AND status = 'Ok'")
    [ "${logged:-0}" -ge 2 ] && break
    sleep 0.5
done

${CLICKHOUSE_CLIENT} -q "
    SELECT 'flushed separately:', uniqExact(flush_query_id), count()
    FROM system.asynchronous_insert_log
    WHERE event_date >= yesterday() AND query_id IN ('${Q_ID}_a', '${Q_ID}_b') AND status = 'Ok'"
