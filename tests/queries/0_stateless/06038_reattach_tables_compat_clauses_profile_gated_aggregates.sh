#!/usr/bin/env bash
# Tags: no-random-detach, no-replicated-database
# no-random-detach: test uses DETACH/ATTACH itself
# no-replicated-database: like the rest of the reattach suite

# 1. A table created with a `COLLATE` or `AUTO_INCREMENT` clause under the compatibility settings that ignore them
#    keeps the clause in its stored definition, and the internal `ATTACH` re-parses it: the table must be attached back.
# 2. A nested `SETTINGS profile = '...'` may bring settings that add sources the hook does not see, so the hook skips it.
# 3. A query naming an aggregate function gated by a setting (`timeSeries*`, `sequenceNextNode`) is skipped:
#    it may be rejected with `UNKNOWN_AGGREGATE_FUNCTION` after the hook.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh
# shellcheck source=./02461_reattach_tables.lib
. "$CURDIR"/02461_reattach_tables.lib

PROFILE="profile_06038_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS t_reattach_auto_increment"
${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS t_reattach_collate"
${CLICKHOUSE_CLIENT} -q "DROP SETTINGS PROFILE IF EXISTS ${PROFILE}"

echo "--- compatibility clauses"
${CLICKHOUSE_CLIENT} --compatibility_ignore_auto_increment_in_create_table 1 -q "CREATE TABLE t_reattach_auto_increment (a UInt64 AUTO_INCREMENT) ENGINE = MergeTree ORDER BY tuple()"
${CLICKHOUSE_CLIENT} --compatibility_ignore_collation_in_create_table 1 -q "CREATE TABLE t_reattach_collate (s String COLLATE utf8_unicode_ci) ENGINE = MergeTree ORDER BY tuple()"
${CLICKHOUSE_CLIENT} -q "INSERT INTO t_reattach_auto_increment VALUES (1)"
${CLICKHOUSE_CLIENT} -q "INSERT INTO t_reattach_collate VALUES ('a')"
check_if_detached "SELECT count() FROM t_reattach_auto_increment SETTINGS compatibility_ignore_auto_increment_in_create_table = 0" "t_reattach_auto_increment"
${CLICKHOUSE_CLIENT} -q "SELECT a FROM t_reattach_auto_increment"
check_if_detached "SELECT count() FROM t_reattach_collate SETTINGS compatibility_ignore_collation_in_create_table = 0" "t_reattach_collate"
${CLICKHOUSE_CLIENT} -q "SELECT s FROM t_reattach_collate"

echo "--- nested profile"
${CLICKHOUSE_CLIENT} -q "CREATE SETTINGS PROFILE ${PROFILE} SETTINGS max_threads = 1"
check_if_not_detached "SELECT count() FROM (SELECT a FROM t_reattach_auto_increment SETTINGS profile = '${PROFILE}')" "t_reattach_auto_increment"
# The control: the same query without the profile is reattached.
check_if_detached "SELECT count() FROM (SELECT a FROM t_reattach_auto_increment SETTINGS max_threads = 1)" "t_reattach_auto_increment"

echo "--- setting-gated aggregate functions"
check_fails_kind_without_detach "SELECT sequenceNextNode('forward', 'head')(a, toString(a), a = 1) FROM t_reattach_auto_increment SETTINGS enable_funnel_functions = 0" "t_reattach_auto_increment" "UNKNOWN_AGGREGATE_FUNCTION"
check_fails_kind_without_detach "SELECT timeSeriesLastToGrid(100, 200, 10, 15)(toDateTime(a), toFloat64(a)) FROM t_reattach_auto_increment SETTINGS enable_time_series_aggregate_functions = 0" "t_reattach_auto_increment" "UNKNOWN_AGGREGATE_FUNCTION"
check_fails_kind_without_detach "SELECT arrayReduce('sequenceNextNode(\'forward\', \'head\')', [a], [toString(a)], [a = 1]) FROM t_reattach_auto_increment SETTINGS enable_funnel_functions = 0" "t_reattach_auto_increment" "UNKNOWN_AGGREGATE_FUNCTION"

${CLICKHOUSE_CLIENT} -q "DROP SETTINGS PROFILE ${PROFILE}"
${CLICKHOUSE_CLIENT} -q "DROP TABLE t_reattach_auto_increment"
${CLICKHOUSE_CLIENT} -q "DROP TABLE t_reattach_collate"
