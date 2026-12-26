#!/usr/bin/env bash
# Tags: no-old-analyzer

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# `tests/config/config.d/query_masking_rules.xml` hides `TOPSECRET.TOPSECRET`.
# A query parameter that `{name:String}` cannot read, here an array with a tab, cannot be checked against the rules, so the
# query stores no plan. An array that reads stores one.
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&log_query_plans=1&log_comment=mask_declined_unreadable_parameter&param_c=%5B%09%27find_me_TOPSECRET%5C%27TOPSECRET%27%5D" \
    -d "SELECT count() FROM numbers(10) WHERE has({c:Array(String)}, toString(number)) FORMAT Null"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&log_query_plans=1&log_comment=mask_stored_readable_parameter&param_c=%5B%27a%27%5D" \
    -d "SELECT count() FROM numbers(10) WHERE has({c:Array(String)}, toString(number)) FORMAT Null"

# The `QueryFinish` row of an HTTP query is written after its response is sent.
for _ in $(seq 1 60); do
    ${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
    count=$(${CLICKHOUSE_CLIENT} --query "
        SELECT count() FROM system.query_log
        WHERE current_database = currentDatabase() AND type = 'QueryFinish'
            AND log_comment IN ('mask_declined_unreadable_parameter', 'mask_stored_readable_parameter')")
    [ "$count" -ge 2 ] && break
    sleep 0.5
done
${CLICKHOUSE_CLIENT} --query "
    SELECT log_comment, count(), countIf(position(toJSONString(query_plan), '\"Nodes\"') > 0)
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish'
        AND log_comment IN ('mask_declined_unreadable_parameter', 'mask_stored_readable_parameter')
    GROUP BY log_comment
    ORDER BY log_comment"
