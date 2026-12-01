#!/usr/bin/env bash

# A subcolumn inherits the `SELECT` grant of its column, and a GRANT or REVOKE on the exact subcolumn name
# takes precedence over it, the same way a column grant takes precedence over its table.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

user="u_05257_${CLICKHOUSE_DATABASE}"
role="r_05257_${CLICKHOUSE_DATABASE}"
t="${CLICKHOUSE_DATABASE}.t"

$CLICKHOUSE_CLIENT -q "
DROP USER IF EXISTS $user;
DROP ROLE IF EXISTS $role;
CREATE TABLE t (p Tuple(s String, o String), j JSON) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t VALUES (('s', 'o'), '{\"a\": \"a\", \"b\": \"b\"}');
CREATE USER $user;
CREATE ROLE $role;
"

# Prints `+` or `-` for each of `p`, `p.s`, `p.o`, `j.a`, `j.b` read by the user.
check()
{
    local line="$1:" out
    for column in p p.s p.o j.a j.b; do
        if out=$($CLICKHOUSE_CLIENT --user "$user" -q "SELECT $column FROM t FORMAT Null" 2>&1); then
            line="$line $column+"
        elif echo "$out" | grep -q 'ACCESS_DENIED'; then
            line="$line $column-"
        else
            line="$line $column:$out"
        fi
    done
    echo "$line"
}

reset()
{
    $CLICKHOUSE_CLIENT -q "REVOKE ALL ON *.* FROM $user; REVOKE ALL ON *.* FROM $role; REVOKE $role FROM $user"
}

reset
check "no grants"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT(p) ON $t TO $user"
check "GRANT(p)"

# A grant on a subcolumn name alone also makes the table visible to the analyzer.
reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT(\`p.s\`) ON $t TO $user"
check "GRANT(p.s)"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $user; REVOKE SELECT(p) ON $t FROM $user"
check "GRANT table, REVOKE(p)"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $user; REVOKE SELECT(\`p.s\`) ON $t FROM $user"
check "GRANT table, REVOKE(p.s)"

# The subcolumn inherits nothing that could be revoked, so this REVOKE has no effect.
reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT(p) ON $t TO $user; REVOKE SELECT(\`p.s\`) ON $t FROM $user"
check "GRANT(p), REVOKE(p.s)"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT(\`p.s\`) ON $t TO $user; REVOKE SELECT(p) ON $t FROM $user"
check "GRANT(p.s), REVOKE(p)"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT(\`j.a\`) ON $t TO $user"
check "GRANT(j.a)"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $user; REVOKE SELECT(\`j.a\`) ON $t FROM $user"
check "GRANT table, REVOKE(j.a)"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT(p) ON $t TO $role; GRANT $role TO $user"
check "role: GRANT(p)"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $role; REVOKE SELECT(p) ON $t FROM $role; GRANT $role TO $user"
check "role: GRANT table, REVOKE(p)"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT(\`p.s\`) ON $t TO $role; GRANT $role TO $user"
check "role: GRANT(p.s)"

t2="${CLICKHOUSE_DATABASE}.t2"
$CLICKHOUSE_CLIENT -q "
CREATE TABLE t2 (p Tuple(a Tuple(secret UInt64, visible UInt64), outside UInt64), v Variant(Tuple(a UInt64), String), j JSON)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t2 SELECT ((424242, 7), 9), tuple(1)::Tuple(a UInt64), '{\"c\": {\"d\": 1}}';
"

# A subcolumn read through another one inherits its grants, so a GRANT or REVOKE on `p.a` applies to `p.a.secret`.
check2()
{
    local line="$1:" out
    for column in p p.a p.a.secret p.a.visible p.outside 'v.`Tuple(a UInt64)`' 'v.`Tuple(a UInt64)`.a' j.c 'j.c.:Int64' j.c.d; do
        if out=$($CLICKHOUSE_CLIENT --user "$user" -q "SELECT $column FROM t2 FORMAT Null" 2>&1); then
            line="$line $column+"
        elif echo "$out" | grep -q 'ACCESS_DENIED'; then
            line="$line $column-"
        else
            line="$line $column:$out"
        fi
    done
    echo "$line"
}

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t2 TO $user; REVOKE SELECT(\`p.a\`) ON $t2 FROM $user"
check2 "GRANT table, REVOKE(p.a)"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT(\`p.a\`) ON $t2 TO $user"
check2 "GRANT(p.a)"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t2 TO $user; REVOKE SELECT(\`p.a.secret\`) ON $t2 FROM $user"
check2 "GRANT table, REVOKE(p.a.secret)"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t2 TO $user; REVOKE SELECT(\`v.Tuple(a UInt64)\`) ON $t2 FROM $user"
check2 "GRANT table, REVOKE(v.Tuple(a UInt64))"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t2 TO $user; REVOKE SELECT(\`j.c\`) ON $t2 FROM $user"
check2 "GRANT table, REVOKE(j.c)"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT(\`j.c\`) ON $t2 TO $user"
check2 "GRANT(j.c)"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t2 TO $role; REVOKE SELECT(\`p.a\`) ON $t2 FROM $role; GRANT $role TO $user"
check2 "role: GRANT table, REVOKE(p.a)"

# `prefer_localhost_replica = 0` sends the query to the local shard as the remote user instead of running it in-process.
reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t2 TO $user; REVOKE SELECT(\`p.a\`) ON $t2 FROM $user"
if out=$($CLICKHOUSE_CLIENT -q "SELECT p.a.secret FROM remote('127.0.0.1', currentDatabase(), t2, '$user', '') SETTINGS prefer_localhost_replica = 0 FORMAT Null" 2>&1); then
    echo "remote: p.a.secret+"
elif echo "$out" | grep -q 'ACCESS_DENIED'; then
    echo "remote: p.a.secret-"
else
    echo "remote: p.a.secret:$out"
fi

# Like `GRANT(p), REVOKE(p.s)` above: `p.a` inherits nothing that could be revoked, so this REVOKE has no effect.
reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT(p) ON $t2 TO $user; REVOKE SELECT(\`p.a\`) ON $t2 FROM $user"
check2 "GRANT(p), REVOKE(p.a)"

$CLICKHOUSE_CLIENT -q "
DROP USER $user;
DROP ROLE $role;
DROP TABLE t;
DROP TABLE t2;
"
