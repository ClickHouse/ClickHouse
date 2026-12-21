#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `CREATE HANDLER` classifies the kind of its query. Safe HTTP methods (`GET`, and `HEAD`, which a
# declared `GET` is also served for) always execute in `readonly` mode, so a handler whose query is of a
# kind that `readonly` rejects could never run and is refused at creation time, unless the `METHODS`
# clause lists a mutating method (`POST`, `PUT`, `DELETE`).
#
# Expected behaviour source: the `METHODS` and `AS` clauses of
# `docs/reference/statements/create/handler.mdx` - "a handler whose query modifies data (for example
# `INSERT` or DDL) must allow at least one mutating method - creating such a handler with only read-only
# methods (for example the default `GET`) throws an exception", while `SET TRANSACTION SNAPSHOT` is one of
# the statements that the `readonly` mode does not block and that must therefore list *only* mutating
# methods; and "if that user has full access, the query is only parsed, and the tables it references can
# be missing at the time of the handler creation", which is why the queries below name no real objects.
# Only the kind of the query decides, so each query below is a distinct statement kind.

# Per-test-unique names and URL prefix so parallel tests do not interfere (handlers are global).
DB="${CLICKHOUSE_DATABASE}"
H="hqk_${DB}"
P="/hqk_${DB}"

cleanup() {
    local drops="DROP HANDLER IF EXISTS \`${H}_snap\`; "
    for i in 1 2 3 4; do
        drops+="DROP HANDLER IF EXISTS \`${H}_ro$i\`; "
    done
    $CLICKHOUSE_CLIENT -q "${drops}"
}
trap cleanup EXIT
cleanup

echo "=== read-only query kinds are created over the default (GET) method ==="
# EXISTS, DESCRIBE, EXPLAIN and CHECK read nothing but metadata, so `readonly` runs them unchanged.
$CLICKHOUSE_CLIENT -q "
CREATE HANDLER \`${H}_ro1\` URL '${P}/ro1' AS EXISTS DATABASE system;
CREATE HANDLER \`${H}_ro2\` URL '${P}/ro2' AS DESCRIBE TABLE system.one;
CREATE HANDLER \`${H}_ro3\` URL '${P}/ro3' AS EXPLAIN SELECT 1;
CREATE HANDLER \`${H}_ro4\` URL '${P}/ro4' AS CHECK TABLE system.one;
"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.handlers WHERE startsWith(name, '${H}_ro')"

echo "=== SET TRANSACTION SNAPSHOT is not rejected by its kind: mutating-only methods create it ==="
# Transaction control runs under the `readonly = 2` that safe methods set, so the kind is not rejected.
$CLICKHOUSE_CLIENT -q "CREATE HANDLER \`${H}_snap\` URL '${P}/snap' METHODS (POST) AS SET TRANSACTION SNAPSHOT 1"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.handlers WHERE name = '${H}_snap'"

echo "=== but its transaction-state side effect forbids the safe default method ==="
# The second fence: a statement whose effect survives `readonly` must list *only* mutating methods.
$CLICKHOUSE_CLIENT -q "CREATE HANDLER \`${H}_snap2\` URL '${P}/snap2' AS SET TRANSACTION SNAPSHOT 1" 2>&1 |
    grep -o "BAD_ARGUMENTS" | head -1

echo "=== mutating query kinds are rejected when every declared method is safe ==="
i=0
while IFS= read -r q; do
    i=$((i + 1))
    res=$($CLICKHOUSE_CLIENT -q "CREATE HANDLER \`${H}_mut$i\` URL '${P}/mut$i' AS $q" 2>&1 |
        grep -o "BAD_ARGUMENTS" | head -1)
    echo "$q -> ${res:-created}"
done <<'KINDS'
DELETE FROM system.one WHERE 1
UPDATE system.one SET dummy = 1 WHERE 1
UNDROP TABLE missing_table
RENAME TABLE missing_a TO missing_b
OPTIMIZE TABLE system.one
REVOKE SELECT ON *.* FROM missing_user
MOVE USER missing_user TO local_directory
KILL MUTATION WHERE 1
COPY missing_table FROM 'missing.csv'
SNAPSHOT TABLE system.one TO Disk('backups', 'missing')
KINDS

echo "=== none of the rejected handlers exists ==="
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.handlers WHERE startsWith(name, '${H}_mut') OR name = '${H}_snap2'"
