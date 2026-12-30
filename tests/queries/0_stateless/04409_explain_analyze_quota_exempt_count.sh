#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u04409_${CLICKHOUSE_DATABASE}"
role="r04409_${CLICKHOUSE_DATABASE}"
quota="q04409_${CLICKHOUSE_DATABASE}"

# EXPLAIN ANALYZE executes the inner SELECT, so it must follow the same query-count quota
# (QUERY_SELECTS) rules as running that SELECT directly. Quota-exempt sources such as
# system.one set ignore_quota during planning, so EXPLAIN ANALYZE over them must not consume
# the query-count quota, while a non-exempt source (e.g. numbers()) must still be charged.

${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${quota}"
${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${user}"
${CLICKHOUSE_CLIENT} -q "DROP ROLE IF EXISTS ${role}"

${CLICKHOUSE_CLIENT} -q "CREATE ROLE ${role}"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${user}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON *.* TO ${role}"
${CLICKHOUSE_CLIENT} -q "GRANT ${role} TO ${user}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${quota} KEYED BY user_name FOR INTERVAL 100 YEAR MAX query_selects = 1 TO ${role}"

# Exempt source: EXPLAIN ANALYZE over system.one must not consume query_selects. Running it
# twice does not exhaust the MAX query_selects = 1 budget, so the first non-exempt query below
# still succeeds - if the exempt queries had been charged, that first one would already be rejected.
${CLICKHOUSE_CLIENT} --user ${user} --send_logs_level=none -q "EXPLAIN ANALYZE SELECT dummy FROM system.one" > /dev/null 2>&1
${CLICKHOUSE_CLIENT} --user ${user} --send_logs_level=none -q "EXPLAIN ANALYZE SELECT dummy FROM system.one" > /dev/null 2>&1

# Non-exempt source: EXPLAIN ANALYZE must consume query_selects, so the first succeeds and the
# second is rejected.
echo "first non-exempt EXPLAIN ANALYZE:"
${CLICKHOUSE_CLIENT} --user ${user} --send_logs_level=none -q "EXPLAIN ANALYZE SELECT number FROM numbers(1)" 2>&1 | grep -o 'QUOTA_EXCEEDED'
echo "non-exempt query exit code: ${PIPESTATUS[0]}"
echo "second non-exempt EXPLAIN ANALYZE:"
${CLICKHOUSE_CLIENT} --user ${user} --send_logs_level=none -q "EXPLAIN ANALYZE SELECT number FROM numbers(1)" 2>&1 | grep -o 'QUOTA_EXCEEDED'

${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${quota}"
${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${user}"
${CLICKHOUSE_CLIENT} -q "DROP ROLE IF EXISTS ${role}"
