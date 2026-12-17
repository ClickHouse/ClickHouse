#!/usr/bin/env bash

# Regression test for access checks on dynamic subcolumns when a shorter dynamic column and a
# longer dotted real column coexist (e.g. `json JSON` and `json.a JSON`, where `json.a` is a real
# column whose name contains a dot).
#
# Of the dynamic paths, identifier resolution takes the most specific one, so `SELECT json.a.b`
# reads from `json.a` (the path `b`), never from the `json` column. The access check must authorize
# the same column: it must require `SELECT(json.a)`, NOT `SELECT(json)`. A grant on a column the query
# does not read must never authorize it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

USER="test_user_04503_${CLICKHOUSE_DATABASE}"
DB="${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${USER}"
$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${DB}.t_json_competing"
$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${DB}.t_map_ephemeral"

$CLICKHOUSE_CLIENT -q "CREATE TABLE ${DB}.t_json_competing (id UInt32, json JSON, \`json.a\` JSON) ENGINE = Memory"
$CLICKHOUSE_CLIENT -q "INSERT INTO ${DB}.t_json_competing (id, json, \`json.a\`) VALUES (1, '{\"a\": {\"b\": 42}}', '{\"b\": 1}')"

$CLICKHOUSE_CLIENT -q "CREATE USER ${USER}"

# A grant on the dotted real column `json.a` covers `json.a.b`, which resolves through `json.a`.
$CLICKHOUSE_CLIENT -q "GRANT SELECT(\`json.a\`) ON ${DB}.t_json_competing TO ${USER}"

echo "=== json.a.b with SELECT(\`json.a\`) only (allowed) ==="
$CLICKHOUSE_CLIENT --user "${USER}" -q "SELECT json.a.b FROM ${DB}.t_json_competing"

echo "=== \`json.a\` column with SELECT(\`json.a\`) (allowed) ==="
if $CLICKHOUSE_CLIENT --user "${USER}" -q "SELECT \`json.a\` FROM ${DB}.t_json_competing FORMAT Null" 2>/dev/null; then
    echo "OK"
else
    echo "UNEXPECTED_DENIED"
fi

# Swap the grant: `SELECT(json)` must NOT cover `json.a.b`. Assert on access (ACCESS_DENIED) rather than the value.
$CLICKHOUSE_CLIENT -q "REVOKE SELECT(\`json.a\`) ON ${DB}.t_json_competing FROM ${USER}"
$CLICKHOUSE_CLIENT -q "GRANT SELECT(json) ON ${DB}.t_json_competing TO ${USER}"

echo "=== json.a.b with SELECT(json) (denied) ==="
$CLICKHOUSE_CLIENT --user "${USER}" -q "SELECT json.a.b FROM ${DB}.t_json_competing FORMAT Null" 2>&1 | grep -o 'ACCESS_DENIED' | head -1

# ... and must NOT cover the separate `json.a` real column.
echo "=== \`json.a\` column with SELECT(json) only (denied) ==="
$CLICKHOUSE_CLIENT --user "${USER}" -q "SELECT \`json.a\` FROM ${DB}.t_json_competing FORMAT Null" 2>&1 | grep -o 'ACCESS_DENIED' | head -1

# An EPHEMERAL column has no data, so `a.key_x.y` is the key `x.y` of the Map column `a`, also for the
# access check, not the element `y` of the EPHEMERAL column `a.key_x`.
$CLICKHOUSE_CLIENT -q "CREATE TABLE ${DB}.t_map_ephemeral (a Map(String, UInt64), \`a.key_x\` Tuple(y UInt64) EPHEMERAL) ENGINE = MergeTree ORDER BY tuple()"
$CLICKHOUSE_CLIENT -q "INSERT INTO ${DB}.t_map_ephemeral (a) VALUES (map('x.y', 7))"
$CLICKHOUSE_CLIENT -q "GRANT SELECT(\`a.key_x\`) ON ${DB}.t_map_ephemeral TO ${USER}"

echo "=== a.key_x.y with SELECT(\`a.key_x\`) only (denied) ==="
$CLICKHOUSE_CLIENT --user "${USER}" -q "SELECT a.key_x.y FROM ${DB}.t_map_ephemeral FORMAT Null" 2>&1 | grep -o 'ACCESS_DENIED' | head -1

$CLICKHOUSE_CLIENT -q "GRANT SELECT(a) ON ${DB}.t_map_ephemeral TO ${USER}"
echo "=== a.key_x.y with SELECT(a) (allowed) ==="
$CLICKHOUSE_CLIENT --user "${USER}" -q "SELECT a.key_x.y FROM ${DB}.t_map_ephemeral"

$CLICKHOUSE_CLIENT -q "DROP TABLE ${DB}.t_json_competing"
$CLICKHOUSE_CLIENT -q "DROP TABLE ${DB}.t_map_ephemeral"
$CLICKHOUSE_CLIENT -q "DROP USER ${USER}"
