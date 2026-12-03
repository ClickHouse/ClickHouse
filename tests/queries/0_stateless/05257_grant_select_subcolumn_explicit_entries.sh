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

# The same rule holds on storages that read a subcolumn through its column, and for `getSubcolumn`, an alias of its column, filters and correlated subqueries.
$CLICKHOUSE_CLIENT -q "
CREATE TABLE t_mergetree (k UInt8, p Tuple(a Tuple(secret UInt64, visible UInt64), outside UInt64)) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_stripelog (k UInt8, p Tuple(a Tuple(secret UInt64, visible UInt64), outside UInt64)) ENGINE = StripeLog;
CREATE TABLE t_join (k UInt8, p Tuple(a Tuple(secret UInt64, visible UInt64), outside UInt64)) ENGINE = Join(ANY, LEFT, k) SETTINGS join_use_nulls = 0;
INSERT INTO t_mergetree VALUES (1, ((424242, 7), 9));
INSERT INTO t_stripelog VALUES (1, ((424242, 7), 9));
INSERT INTO t_join VALUES (1, ((424242, 7), 9));
CREATE VIEW t_pv AS SELECT p FROM t_mergetree WHERE {x:UInt8} = 1;
"

# Prints the line `$1` followed by `<label>+` or `<label>-` for each `<label>|<query>` argument run by the user.
print_probes()
{
    local line="$1" out label query entry
    shift
    for entry in "$@"; do
        label="${entry%%|*}"
        query="${entry#*|}"
        if out=$($CLICKHOUSE_CLIENT --user "$user" -q "$query FORMAT Null" 2>&1); then
            line="$line $label+"
        elif echo "$out" | grep -q 'ACCESS_DENIED'; then
            line="$line $label-"
        else
            line="$line $label:$out"
        fi
    done
    echo "$line"
}

# Prints `+` or `-` for each way of reading from table `$1` by the user. A `Join` table joins only with its own kind and
# strictness, so it has no `outer_join` probe, and only `MergeTree` supports PREWHERE.
check_table()
{
    local table="$1"
    local queries=(
        "p|SELECT p FROM $table"
        "p.a|SELECT p.a FROM $table"
        "p.a.secret|SELECT p.a.secret FROM $table"
        "p.a.visible|SELECT p.a.visible FROM $table"
        "getSubcolumn|SELECT getSubcolumn(p, 'a.secret') FROM $table"
        "alias|SELECT p AS q, q.a.secret FROM $table"
        "filter|SELECT count() FROM $table SETTINGS additional_table_filters = {'$table': 'p.a.secret >= p.a.visible'}"
        "correlated|SELECT count() FROM $table AS x WHERE EXISTS (SELECT 1 WHERE x.p.a.secret >= x.p.a.visible)"
    )
    if [ "$table" != "t_join" ]; then
        queries+=("outer_join|SELECT y.p.a.secret FROM (SELECT toUInt8(1) AS k) AS x LEFT JOIN $table AS y ON x.k = y.k SETTINGS join_use_nulls = 1")
    fi
    if [ "$table" = "t_mergetree" ]; then
        queries+=("prewhere|SELECT count() FROM $table PREWHERE getSubcolumn(p, 'a.secret') >= 0")
    fi
    print_probes "$2 $table:" "${queries[@]}"
}

for table in t_mergetree t_stripelog t_join; do
    reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.$table TO $user; REVOKE SELECT(\`p.a.secret\`) ON ${CLICKHOUSE_DATABASE}.$table FROM $user"
    check_table "$table" "GRANT table, REVOKE(p.a.secret)"

    reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT(k, p) ON ${CLICKHOUSE_DATABASE}.$table TO $user; REVOKE SELECT(\`p.a.secret\`) ON ${CLICKHOUSE_DATABASE}.$table FROM $user"
    check_table "$table" "GRANT(k, p), REVOKE(p.a.secret)"
done

# A parameterized view runs the same check. It reads subcolumns itself, so only `getSubcolumn` reads one through its column.
pv_queries=(
    "p|SELECT p FROM t_pv(x = 1)"
    "p.a.secret|SELECT p.a.secret FROM t_pv(x = 1)"
    "getSubcolumn|SELECT getSubcolumn(p, 'a.secret') FROM t_pv(x = 1)"
)
reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_mergetree TO $user; GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_pv TO $user; REVOKE SELECT(\`p.a.secret\`) ON ${CLICKHOUSE_DATABASE}.t_pv FROM $user"
print_probes "GRANT table, REVOKE(p.a.secret) t_pv:" "${pv_queries[@]}"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_mergetree TO $user; GRANT SELECT(p) ON ${CLICKHOUSE_DATABASE}.t_pv TO $user; REVOKE SELECT(\`p.a.secret\`) ON ${CLICKHOUSE_DATABASE}.t_pv FROM $user"
print_probes "GRANT(p), REVOKE(p.a.secret) t_pv:" "${pv_queries[@]}"

$CLICKHOUSE_CLIENT -q "
DROP VIEW t_pv;
DROP TABLE t_mergetree;
DROP TABLE t_stripelog;
DROP TABLE t_join;
"

$CLICKHOUSE_CLIENT -q "
DROP USER $user;
DROP ROLE $role;
DROP TABLE t;
"
