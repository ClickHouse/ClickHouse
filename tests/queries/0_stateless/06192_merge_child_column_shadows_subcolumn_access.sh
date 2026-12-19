#!/usr/bin/env bash

# A `Merge` table reads its subcolumn `t.a` from a child that also declares a column of its own named `t.a`. The child
# serves the subcolumn from its column `t`, so the access check of the child authorizes `t`, not the child's `t.a`.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

user="test_user_06192_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS mrg;
DROP USER IF EXISTS $user;

CREATE TABLE src (id UInt32, t Tuple(a UInt8), \`t.a\` UInt8) ENGINE = Memory;
INSERT INTO src VALUES (2, tuple(2), 99);
CREATE TABLE mrg (id UInt32, t Tuple(a UInt8)) ENGINE = Merge(currentDatabase(), '^src\$');

CREATE USER $user;
GRANT SELECT ON $CLICKHOUSE_DATABASE.mrg TO $user;
"

run()
{
    local label="$1" out
    echo "=== $label ==="
    out=$($CLICKHOUSE_CLIENT --user "$user" -q "SELECT id, t.a FROM mrg" 2>&1)
    if [ $? -eq 0 ]; then
        echo "$out"
    elif echo "$out" | grep -q 'ACCESS_DENIED'; then
        echo "ACCESS_DENIED"
    else
        echo "$out"
    fi
}

$CLICKHOUSE_CLIENT -q "GRANT SELECT(id, t) ON $CLICKHOUSE_DATABASE.src TO $user;"
run "SELECT(id, t) authorizes t.a"
$CLICKHOUSE_CLIENT -q "REVOKE SELECT ON $CLICKHOUSE_DATABASE.src FROM $user;"

$CLICKHOUSE_CLIENT -q "GRANT SELECT(id, \`t.a\`) ON $CLICKHOUSE_DATABASE.src TO $user;"
run "SELECT(id, \`t.a\`) does not"
$CLICKHOUSE_CLIENT -q "REVOKE SELECT ON $CLICKHOUSE_DATABASE.src FROM $user;"

# A `Distributed` child whose `t` is an `ALIAS` runs the query itself.
$CLICKHOUSE_CLIENT -q "
DROP TABLE IF EXISTS dsrc;
DROP TABLE IF EXISTS dist;
DROP TABLE IF EXISTS dmrg;

CREATE TABLE dsrc (id UInt32, \`t.a\` UInt8) ENGINE = Memory;
INSERT INTO dsrc VALUES (2, 99);
CREATE TABLE dist (id UInt32, t Tuple(a UInt8) ALIAS tuple(toUInt8(id)), \`t.a\` UInt8) ENGINE = Distributed(test_shard_localhost, currentDatabase(), dsrc);
CREATE TABLE dmrg (id UInt32, t Tuple(a UInt8)) ENGINE = Merge(currentDatabase(), '^dist\$');

GRANT SELECT ON $CLICKHOUSE_DATABASE.dmrg TO $user;
GRANT SELECT(id, t) ON $CLICKHOUSE_DATABASE.dist TO $user;
-- With serialize_query_plan = 1 the initiator plans the shard query as this user.
GRANT SELECT(id) ON $CLICKHOUSE_DATABASE.dsrc TO $user;
"

echo "=== SELECT(id, t) on a Distributed child does not read its t.a ==="
$CLICKHOUSE_CLIENT --user "$user" -q "SELECT id FROM dmrg WHERE t.a = 99 SETTINGS prefer_localhost_replica = 0"
$CLICKHOUSE_CLIENT --user "$user" -q "SELECT id, t.a FROM dmrg WHERE t.a = 2 SETTINGS prefer_localhost_replica = 0"

$CLICKHOUSE_CLIENT -q "
DROP USER $user;
DROP TABLE dmrg;
DROP TABLE dist;
DROP TABLE dsrc;
DROP TABLE mrg;
DROP TABLE src;
"
