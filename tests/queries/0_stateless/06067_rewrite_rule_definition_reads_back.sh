#!/usr/bin/env bash

# The definition of a rule is stored as the text the user wrote, and it is read back with the default
# parser settings: at server startup, on a reload, in `ALTER RULE` and in `system.query_rules`.
# So `CREATE RULE` and `ALTER RULE` refuse a definition that the session parses differently from that,
# instead of storing a rule that cannot be read back, or that is another rule when it is read back.
# `allow_settings_after_format_in_insert` is such a setting: it lets `SETTINGS` follow the `FORMAT` of an `INSERT`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Rule names are global; make them unique per test database so the test is parallel-safe.
RULE="rule_reads_back_${CLICKHOUSE_DATABASE}"
SOURCE="SELECT '${RULE}'"
INSERT_FORMAT_SETTINGS="INSERT INTO ${CLICKHOUSE_DATABASE}.t SELECT 1 FORMAT TSV SETTINGS max_threads = 1"

$CLICKHOUSE_CLIENT -q "CREATE TABLE t (x UInt8) ENGINE = Memory"

echo "--- CREATE RULE: the default parser does not accept SETTINGS after FORMAT"
$CLICKHOUSE_CLIENT --allow_settings_after_format_in_insert 1 -q "CREATE RULE ${RULE} AS (${SOURCE}) REWRITE TO (${INSERT_FORMAT_SETTINGS})" 2>&1 \
    | grep -o -m1 "is parsed with the default settings when it is read back"

echo "--- CREATE RULE: the default parser gives the SETTINGS to the EXPLAIN, not to the INSERT"
$CLICKHOUSE_CLIENT --allow_settings_after_format_in_insert 1 -q "CREATE RULE ${RULE} AS (${SOURCE}) REWRITE TO (EXPLAIN SYNTAX ${INSERT_FORMAT_SETTINGS})" 2>&1 \
    | grep -o -m1 "parsed like that it is a different rule"

echo "--- nothing is stored"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.query_rules WHERE name = '${RULE}'"

echo "--- a definition that does not depend on the setting is accepted with the setting on"
$CLICKHOUSE_CLIENT --allow_settings_after_format_in_insert 1 -q "CREATE RULE ${RULE} AS (${SOURCE}) REWRITE TO (INSERT INTO ${CLICKHOUSE_DATABASE}.t SETTINGS max_threads = 1 SELECT 1)"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.query_rules WHERE name = '${RULE}'"

echo "--- ALTER RULE refuses the same definitions and keeps the rule as it was"
$CLICKHOUSE_CLIENT --allow_settings_after_format_in_insert 1 -q "ALTER RULE ${RULE} AS (${SOURCE}) REWRITE TO (${INSERT_FORMAT_SETTINGS})" 2>&1 \
    | grep -o -m1 "is parsed with the default settings when it is read back"
$CLICKHOUSE_CLIENT --allow_settings_after_format_in_insert 1 -q "ALTER RULE ${RULE} AS (${SOURCE}) REWRITE TO (EXPLAIN SYNTAX ${INSERT_FORMAT_SETTINGS})" 2>&1 \
    | grep -o -m1 "parsed like that it is a different rule"
$CLICKHOUSE_CLIENT -q "SELECT rule LIKE '%SETTINGS max_threads = 1 SELECT 1%' FROM system.query_rules WHERE name = '${RULE}'"

echo "--- the rule works"
$CLICKHOUSE_CURL -sS "${CLICKHOUSE_URL}&query_rules=${RULE}&async_insert=0" --data-binary "${SOURCE}"
$CLICKHOUSE_CLIENT -q "SELECT x FROM t"

echo "--- with the setting off the SETTINGS belong to the EXPLAIN in the session and in the storage alike"
$CLICKHOUSE_CLIENT -q "ALTER RULE ${RULE} AS (${SOURCE}) REWRITE TO (EXPLAIN SYNTAX ${INSERT_FORMAT_SETTINGS})"
$CLICKHOUSE_CLIENT -q "SELECT rule LIKE '%EXPLAIN SYNTAX%' FROM system.query_rules WHERE name = '${RULE}'"

$CLICKHOUSE_CLIENT -q "
    DROP RULE ${RULE};
    DROP TABLE t;
"
