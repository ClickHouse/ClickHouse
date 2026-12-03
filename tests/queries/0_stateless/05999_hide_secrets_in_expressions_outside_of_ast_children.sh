#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `HMAC` function is not available in the fast test build

# Some queries keep expressions in fields and not among the children of the AST: the conditions of a row policy (`USING`),
# the expressions of a masking policy (`UPDATE`, `WHERE`), the function of `APPLY`, the assignments of `TTL ... GROUP BY ... SET`,
# the `WHERE` and `LIMIT` of `SHOW` queries, the partition of `CHECK TABLE`. Such a query did not report that it has
# secret parts, so its text was written to `system.query_log` and to the server log as it is, with the secret arguments
# of the functions in these expressions (here, the key of `HMAC`).
# Each statement below has its own secret, so a leak points at the statement.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `system.text_log` is large, and what this test reads of it is bounded by the time of the test.
test_start=$(${CLICKHOUSE_CLIENT} --query "SELECT toUnixTimestamp(now())")

${CLICKHOUSE_CLIENT} --query "CREATE TABLE t (id UInt64, d Date, email String) ENGINE = MergeTree PARTITION BY id ORDER BY id"

function run()
{
    local name="$1"
    local secret="$2"
    local query="$3"
    local query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_${name}"

    # Masking policies are available only in ClickHouse Cloud: elsewhere the query fails, but only after it is logged.
    ${CLICKHOUSE_CLIENT} --log_queries=1 --query_id="$query_id" --query "$query" > /dev/null 2>&1

    ${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log, text_log"

    echo "--- $name"
    ${CLICKHOUSE_CLIENT} --query "
        SELECT
            count() > 0,
            countIf(position(query, '[HIDDEN]') = 0),
            countIf(position(query, '$secret') > 0)
        FROM system.query_log
        WHERE current_database = currentDatabase() AND event_date >= yesterday() AND query_id = '$query_id'"
    ${CLICKHOUSE_CLIENT} --query "
        SELECT
            countIf(position(message, '[HIDDEN]') > 0) > 0,
            countIf(position(message, '$secret') > 0)
        FROM system.text_log
        WHERE event_time >= $test_start AND query_id = '$query_id'"
}

run create_row_policy secret_05999_1 \
    "CREATE ROW POLICY p_05999 ON t USING email = hex(HMAC('sha256', toString(id), 'secret_05999_1')) TO ALL"
run alter_row_policy secret_05999_2 \
    "ALTER ROW POLICY p_05999 ON t USING email = hex(HMAC('sha256', toString(id), 'secret_05999_2'))"
run create_masking_policy_update secret_05999_3 \
    "CREATE MASKING POLICY m_05999 ON t UPDATE email = hex(HMAC('sha256', email, 'secret_05999_3')) TO ALL"
run create_masking_policy_where secret_05999_4 \
    "CREATE MASKING POLICY OR REPLACE m_05999 ON t UPDATE email = '***' WHERE email = hex(HMAC('sha256', toString(id), 'secret_05999_4')) TO ALL"
run alter_masking_policy secret_05999_5 \
    "ALTER MASKING POLICY m_05999 ON t UPDATE email = hex(HMAC('sha256', email, 'secret_05999_5'))"

# The secrets are hidden in the same way when the policies are shown.
${CLICKHOUSE_CLIENT} --query "SHOW CREATE ROW POLICY p_05999 ON t"
${CLICKHOUSE_CLIENT} --query "SELECT select_filter FROM system.row_policies WHERE short_name = 'p_05999' AND database = currentDatabase()"

${CLICKHOUSE_CLIENT} --query "DROP ROW POLICY p_05999 ON t"
${CLICKHOUSE_CLIENT} --query "DROP MASKING POLICY IF EXISTS m_05999 ON t" > /dev/null 2>&1

run apply_lambda secret_05999_6 \
    "SELECT * APPLY(x -> hex(HMAC('sha256', toString(x), 'secret_05999_6'))) FROM t"
run ttl_group_by secret_05999_7 \
    "CREATE TABLE t_ttl (id UInt64, d Date, email String) ENGINE = MergeTree ORDER BY id
        TTL d + INTERVAL 1 DAY GROUP BY id SET email = hex(HMAC('sha256', any(email), 'secret_05999_7'))"
run show_tables secret_05999_8 \
    "SHOW TABLES WHERE name = hex(HMAC('sha256', 'a', 'secret_05999_8a')) LIMIT length(HMAC('sha256', 'a', 'secret_05999_8b'))"
run show_columns secret_05999_9 \
    "SHOW COLUMNS FROM t WHERE field = hex(HMAC('sha256', 'a', 'secret_05999_9a')) LIMIT length(HMAC('sha256', 'a', 'secret_05999_9b'))"
run show_indexes secret_05999_10 \
    "SHOW INDEXES FROM t WHERE key_name = hex(HMAC('sha256', 'a', 'secret_05999_10'))"
run check_table secret_05999_11 \
    "CHECK TABLE t PARTITION tuple(length(HMAC('sha256', 'a', 'secret_05999_11')))"

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS t_ttl"
${CLICKHOUSE_CLIENT} --query "DROP TABLE t"
