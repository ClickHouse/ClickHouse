#!/usr/bin/env bash

# REVOKE SELECT on a subcolumn also applies to the subcolumns read through it (`p.a.secret` for `p.a`), whatever their
# spelling. A GRANT does not extend to them that way.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_05978_${CLICKHOUSE_DATABASE}"
role="r_05978_${CLICKHOUSE_DATABASE}"
t="${CLICKHOUSE_DATABASE}.t"

$CLICKHOUSE_CLIENT -q "
DROP USER IF EXISTS $user;
DROP ROLE IF EXISTS $role;
CREATE TABLE t (p Tuple(a Tuple(secret UInt64, visible UInt64), outside UInt64), v Variant(Tuple(a UInt64), String), j JSON,
    k JSON(a Tuple(b UInt64)))
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t SELECT ((424242, 7), 9), tuple(1)::Tuple(a UInt64), '{\"c\": {\"d\": 1}}', '{\"a\": {\"b\": 5}}';
CREATE USER $user;
CREATE ROLE $role;
"

# Prints `+` or `-` for each column read by the user.
check()
{
    local line="$1:" out
    for column in p p.a p.a.secret p.a.visible p.outside 'v.`Tuple(a UInt64)`' 'v.`Tuple(a UInt64)`.a' j.c 'j.c.:Int64' j.c.d \
        k.a k.a.b 'k.a.:`Tuple(b UInt64)`' 'k.a.:`Tuple(b UInt64)`.b'; do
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

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $user; REVOKE SELECT(\`p.a\`) ON $t FROM $user"
check "GRANT table, REVOKE(p.a)"

# The REVOKE is dropped as redundant: `p.a.secret` does not inherit the grant on `p.a`.
reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT(\`p.a\`) ON $t TO $user; REVOKE SELECT(\`p.a.secret\`) ON $t FROM $user"
check "GRANT(p.a), REVOKE(p.a.secret)"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $user; REVOKE SELECT(\`p.a.secret\`) ON $t FROM $user"
check "GRANT table, REVOKE(p.a.secret)"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $user; REVOKE SELECT(\`v.Tuple(a UInt64)\`) ON $t FROM $user"
check "GRANT table, REVOKE(v.Tuple(a UInt64))"

# `j.c.d` is a separate JSON path, not a subcolumn of the path `j.c`.
reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $user; REVOKE SELECT(\`j.c\`) ON $t FROM $user"
check "GRANT table, REVOKE(j.c)"

# `k.a.:Tuple(b UInt64)` names the same typed path as `k.a`.
reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $user; REVOKE SELECT(\`k.a\`) ON $t FROM $user"
check "GRANT table, REVOKE(k.a)"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $user; REVOKE SELECT(\`k.a.:\\\`Tuple(b UInt64)\\\`\`) ON $t FROM $user"
check "GRANT table, REVOKE(k.a.:Tuple(b UInt64))"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $role; REVOKE SELECT(\`p.a\`) ON $t FROM $role; GRANT $role TO $user"
check "role: GRANT table, REVOKE(p.a)"

# `prefer_localhost_replica = 0` sends the query to the local shard as the remote user instead of running it in-process.
reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $user; REVOKE SELECT(\`p.a\`) ON $t FROM $user"
if out=$($CLICKHOUSE_CLIENT -q "SELECT p.a.secret FROM remote('127.0.0.1', currentDatabase(), t, '$user', '') SETTINGS prefer_localhost_replica = 0 FORMAT Null" 2>&1); then
    echo "remote: p.a.secret+"
elif echo "$out" | grep -q 'ACCESS_DENIED'; then
    echo "remote: p.a.secret-"
else
    echo "remote: p.a.secret:$out"
fi

# `p.a` inherits nothing that could be revoked, so this REVOKE has no effect.
reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT(p) ON $t TO $user; REVOKE SELECT(\`p.a\`) ON $t FROM $user"
check "GRANT(p), REVOKE(p.a)"

$CLICKHOUSE_CLIENT -q "
DROP USER $user;
DROP ROLE $role;
DROP TABLE t;
"
