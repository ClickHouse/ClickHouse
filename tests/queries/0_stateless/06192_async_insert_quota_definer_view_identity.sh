#!/usr/bin/env bash
# What a materialized view with `SQL SECURITY DEFINER` writes is charged to the quota of its definer, in the bucket
# selected by the identity of the client: its forwarded address for a quota keyed by `forwarded_ip_address`, the
# normalized hash of its `INSERT` for a quota keyed by `normalized_query_hash`. So the asynchronous inserts that reach
# such a view are batched only with the inserts of the same identity, and are charged as synchronous inserts are.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Quotas and users are server-global entities, so scope the names to this test's database.
D=${CLICKHOUSE_DATABASE}
UC="uc_06192_$D"
UA="ua_06192_$D"; QA="qa_06192_$D"
UH="uh_06192_$D"; QH="qh_06192_$D"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS $D.mv_address"
    ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS $D.mv_hash"
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS $QA, $QH"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS $UC, $UA, $UH"
}
cleanup

${CLICKHOUSE_CLIENT} -q "CREATE TABLE src_address (x UInt64) ENGINE = Null"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE src_hash (x UInt64) ENGINE = Null"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE dst (x UInt64) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} -q "CREATE USER $UC, $UA, $UH IDENTIFIED WITH no_password"
${CLICKHOUSE_CLIENT} -q "GRANT INSERT ON $D.src_address TO $UC"
${CLICKHOUSE_CLIENT} -q "GRANT INSERT ON $D.src_hash TO $UC"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON $D.src_address TO $UA"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON $D.src_hash TO $UH"
${CLICKHOUSE_CLIENT} -q "GRANT INSERT ON $D.dst TO $UA, $UH"
${CLICKHOUSE_CLIENT} -q "CREATE MATERIALIZED VIEW mv_address TO dst DEFINER = $UA SQL SECURITY DEFINER AS SELECT x FROM src_address"
${CLICKHOUSE_CLIENT} -q "CREATE MATERIALIZED VIEW mv_hash TO dst DEFINER = $UH SQL SECURITY DEFINER AS SELECT x FROM src_hash"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA $QA KEYED BY forwarded_ip_address FOR INTERVAL 100 YEAR MAX written_rows = 1000 TO $UA"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA $QH KEYED BY normalized_query_hash FOR INTERVAL 100 YEAR MAX written_rows = 1000 TO $UH"

ASYNC="async_insert=1&wait_for_async_insert=1&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_min_ms=500&async_insert_busy_timeout_max_ms=500&async_insert_deduplicate=0"

echo "--- KEYED BY forwarded_ip_address"
${CLICKHOUSE_CURL} -sS -H 'X-Forwarded-For: 10.0.0.1' "${CLICKHOUSE_URL}&user=$UC&$ASYNC" --data-binary "INSERT INTO src_address VALUES (1)" &
${CLICKHOUSE_CURL} -sS -H 'X-Forwarded-For: 10.0.0.2' "${CLICKHOUSE_URL}&user=$UC&$ASYNC" --data-binary "INSERT INTO src_address VALUES (2), (3)" &
wait
${CLICKHOUSE_CLIENT} -q "SELECT quota_key, written_rows FROM system.quotas_usage WHERE quota_name = '$QA' AND written_rows > 0 ORDER BY quota_key"

echo "--- KEYED BY normalized_query_hash"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=$UC&$ASYNC" --data-binary "INSERT INTO src_hash VALUES (4)" &
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=$UC&$ASYNC" --data-binary "INSERT INTO src_hash (x) VALUES (5), (6)" &
wait
${CLICKHOUSE_CLIENT} -q "
    SELECT
        multiIf(
            quota_key = toString(normalizedQueryHash('INSERT INTO src_hash VALUES')), 'INSERT INTO src_hash VALUES',
            quota_key = toString(normalizedQueryHash('INSERT INTO src_hash (x) VALUES')), 'INSERT INTO src_hash (x) VALUES',
            quota_key),
        written_rows
    FROM system.quotas_usage WHERE quota_name = '$QH' AND written_rows > 0 ORDER BY written_rows"

${CLICKHOUSE_CLIENT} -q "SELECT 'rows:', count() FROM dst"

cleanup
