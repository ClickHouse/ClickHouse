#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u04341_${CLICKHOUSE_DATABASE}"
role="r04341_${CLICKHOUSE_DATABASE}"
quota_selects="q04341_selects_${CLICKHOUSE_DATABASE}"

# EXPLAIN ANALYZE executes the inner SELECT, so it must be charged against the
# select-query quota (QUERY_SELECTS) just like a normal SELECT. Plain EXPLAIN does
# not execute the inner query and must stay counted as a generic query only.

# Note: queries like SELECT 1 use system.one, which bypasses quota checks.
# We must use queries with an explicit FROM clause to a non-exempt table.

${CLICKHOUSE_CLIENT} -q "DROP ROLE IF EXISTS ${role}"
${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${user}"
${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${quota_selects}"

${CLICKHOUSE_CLIENT} -q "CREATE ROLE ${role}"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${user}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON *.* TO ${role}"
${CLICKHOUSE_CLIENT} -q "GRANT ${role} TO ${user}"

# ============================================================
# EXPLAIN ANALYZE consumes the select-query quota.
# ============================================================
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${quota_selects} FOR INTERVAL 100 YEAR MAX query_selects = 1 TO ${role}"

${CLICKHOUSE_CLIENT} --user ${user} --send_logs_level=none -q "EXPLAIN ANALYZE SELECT number FROM numbers(1)" > /dev/null 2>&1
${CLICKHOUSE_CLIENT} --user ${user} --send_logs_level=none -q "EXPLAIN ANALYZE SELECT number FROM numbers(1)" 2>&1 | grep -o 'QUOTA_EXCEEDED'

${CLICKHOUSE_CLIENT} -q "DROP QUOTA ${quota_selects}"

${CLICKHOUSE_CLIENT} -q "DROP ROLE IF EXISTS ${role}"
${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${user}"
