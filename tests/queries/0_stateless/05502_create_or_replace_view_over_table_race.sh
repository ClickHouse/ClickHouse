#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# no-parallel: the `PAUSEABLE_ONCE` failpoint `create_or_replace_before_rename` is global, so a `CREATE OR REPLACE`
#   from another test could take the pause.
# no-fasttest: tests that must run alone are kept out of the fast test.
#
# `CREATE OR REPLACE VIEW` must check what it replaces under the `DDLGuard`s of the publishing `EXCHANGE`: a table
# created at that name after the query started must be kept, not dropped with its data.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}_atomic"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "SYSTEM DISABLE FAILPOINT create_or_replace_before_rename"
    ${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS $db"
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} -q "CREATE DATABASE $db ENGINE = Atomic"
${CLICKHOUSE_CLIENT} -q "CREATE VIEW $db.v AS SELECT 1 AS a"

${CLICKHOUSE_CLIENT} -q "SYSTEM ENABLE FAILPOINT create_or_replace_before_rename"

# `v` is still a view when the query starts. It creates its replacement and pauses before publishing it.
q1_log=$(mktemp)
${CLICKHOUSE_CLIENT} -q "CREATE OR REPLACE VIEW $db.v AS SELECT 2 AS b" >/dev/null 2>"$q1_log" &
q1_pid=$!

${CLICKHOUSE_CLIENT} -q "SYSTEM WAIT FAILPOINT create_or_replace_before_rename PAUSE"

${CLICKHOUSE_CLIENT} -q "DROP VIEW $db.v"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE $db.v (a Int) ENGINE = MergeTree ORDER BY a"
${CLICKHOUSE_CLIENT} -q "INSERT INTO $db.v SELECT 1"

${CLICKHOUSE_CLIENT} -q "SYSTEM NOTIFY FAILPOINT create_or_replace_before_rename"
wait $q1_pid

grep -o -m1 'INCORRECT_QUERY' "$q1_log" || cat "$q1_log"
rm -f "$q1_log"

${CLICKHOUSE_CLIENT} -q "SELECT engine FROM system.tables WHERE database = '$db' AND name = 'v'"
${CLICKHOUSE_CLIENT} -q "SELECT * FROM $db.v"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name LIKE '%tmp_replace%'"
