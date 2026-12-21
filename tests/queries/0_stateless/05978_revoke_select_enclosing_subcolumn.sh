#!/usr/bin/env bash

# REVOKE SELECT on a subcolumn denies every read of its column that may return its data: the subcolumn, the subcolumns read
# through it (in any spelling), its parents, the whole column and the subcolumns that share data with it. Only different
# elements of a `Tuple` and different paths of `JSON` stay readable. A REVOKE that cannot be stored is refused.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_05978_${CLICKHOUSE_DATABASE}"
role="r_05978_${CLICKHOUSE_DATABASE}"
observer="o_05978_${CLICKHOUSE_DATABASE}"
db="${CLICKHOUSE_DATABASE}"
t="$db.t"

$CLICKHOUSE_CLIENT -q "
DROP USER IF EXISTS $user;
DROP USER IF EXISTS $observer;
DROP ROLE IF EXISTS $role;
CREATE TABLE t (p Tuple(a Tuple(secret UInt64, visible UInt64), outside UInt64), v Variant(Tuple(a UInt64), String), j JSON,
    k JSON(a Tuple(b UInt64)), m Map(String, UInt64), n Array(Tuple(x UInt64, y UInt64)), x Nullable(UInt64))
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t SELECT ((424242, 7), 9), tuple(1)::Tuple(a UInt64), '{\"c\": {\"d\": 1}}', '{\"a\": {\"b\": 5}}', map('k', 1), [(1, 2)], 3;
CREATE TABLE t_stripelog (p Tuple(a Tuple(secret UInt64, visible UInt64), outside UInt64)) ENGINE = StripeLog;
CREATE TABLE t_join (k UInt8, p Tuple(a Tuple(secret UInt64, visible UInt64), outside UInt64)) ENGINE = Join(ANY, LEFT, k);
INSERT INTO t_stripelog VALUES (((424242, 7), 9));
INSERT INTO t_join VALUES (1, ((424242, 7), 9));
CREATE TABLE t_merge ENGINE = Merge(currentDatabase(), '^t\$');
CREATE TABLE t_set (p Tuple(a UInt64, b UInt64)) ENGINE = Set;
INSERT INTO t_set VALUES ((1, 2));
CREATE VIEW t_view SQL SECURITY INVOKER AS SELECT p FROM t;
CREATE TABLE t_dot (a UInt64, \`a.b\` UInt64, \`a.c\` Tuple(d UInt64)) ENGINE = MergeTree ORDER BY tuple();
CREATE USER $user;
CREATE USER $observer;
CREATE ROLE $role;
"

# Prints `<label>+` or `<label>-` for each `<label>|<query>` argument run by the user.
probe()
{
    local line="$1:" out label query entry
    shift
    for entry in "$@"; do
        label="${entry%%|*}"
        query="${entry#*|}"
        out=$(${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=$user" --data-binary "$query FORMAT Null" 2>&1)
        if [ -z "$out" ]; then
            line="$line $label+"
        elif echo "$out" | grep -q 'ACCESS_DENIED'; then
            line="$line $label-"
        else
            line="$line $label:$out"
        fi
    done
    echo "$line"
}

columns=(p p.a p.a.secret p.a.visible p.outside v 'v.`Tuple(a UInt64)`' 'v.`Tuple(a UInt64)`.a' v.String j j.c 'j.c.:Int64' j.c.d
    'j.^c' k k.a k.a.b 'k.a.:`Tuple(b UInt64)`' 'k.a.:`Tuple(b UInt64)`.b' m m.keys m.values n n.x n.y n.size0 x x.null)

# Prints `+` or `-` for each column of `t` read by the user.
check()
{
    local queries=() column
    for column in "${columns[@]}"; do
        queries+=("$column|SELECT $column FROM t")
    done
    probe "$1" "${queries[@]}"
}

# Prints `OK` or the error code of a GRANT or REVOKE query, then the column grants of the user.
run_grant()
{
    local out label="${1//"$db."/}"
    label="${label//"$user"/u}"
    if out=$($CLICKHOUSE_CLIENT -q "$1" 2>&1); then
        echo "$label: OK"
    else
        echo "$label: $(echo "$out" | grep -o 'INVALID_GRANT' | head -1)"
    fi
    $CLICKHOUSE_CLIENT -q "SELECT access_type, column, is_partial_revoke FROM system.grants WHERE user_name = '$user' AND column IS NOT NULL ORDER BY column FORMAT CSV"
}

# Like `run_grant`, for a REVOKE query run by a user without the grant option.
run_revoke_as_observer()
{
    local out label="${1//"$db."/}"
    label="observer: ${label//"$user"/u}"
    if out=$($CLICKHOUSE_CLIENT --user "$observer" -q "$1" 2>&1); then
        echo "$label: OK"
    else
        echo "$label: $(echo "$out" | grep -oE 'INVALID_GRANT|ACCESS_DENIED' | head -1)"
    fi
    $CLICKHOUSE_CLIENT -q "SELECT access_type, column, is_partial_revoke FROM system.grants WHERE user_name = '$user' AND column IS NOT NULL ORDER BY column FORMAT CSV"
}

reset()
{
    $CLICKHOUSE_CLIENT -q "REVOKE ALL ON *.* FROM $user; REVOKE ALL ON *.* FROM $role; REVOKE $role FROM $user"
}

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $user; REVOKE SELECT(\`p.a.secret\`) ON $t FROM $user"
check "GRANT table, REVOKE(p.a.secret)"
probe "GRANT table, REVOKE(p.a.secret)" \
    "toJSONString|SELECT toJSONString(p) FROM t" \
    "p.*|SELECT p.* FROM t" \
    "untuple|SELECT untuple(p) FROM t" \
    "positional|SELECT p.1.2 FROM t" \
    "getSubcolumn|SELECT getSubcolumn(p, 'outside') FROM t" \
    "tupleElement0|SELECT tupleElement(p, 'outside') FROM t SETTINGS optimize_functions_to_subcolumns = 0" \
    "tupleElement1|SELECT tupleElement(p, 'outside') FROM t SETTINGS optimize_functions_to_subcolumns = 1" \
    "*|SELECT * FROM t" \
    "* EXCEPT p|SELECT * EXCEPT p FROM t" \
    "count|SELECT count() FROM t" \
    "alias|SELECT q.a.secret FROM (SELECT p AS q FROM t)" \
    "filter|SELECT count() FROM t SETTINGS additional_table_filters = {'t': 'p.a.secret > 0'}" \
    "prewhere|SELECT count() FROM t PREWHERE getSubcolumn(p, 'a.secret') > 0"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $user; REVOKE SELECT(\`p.a\`) ON $t FROM $user"
check "GRANT table, REVOKE(p.a)"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $user; REVOKE SELECT(\`v.Tuple(a UInt64)\`) ON $t FROM $user"
check "GRANT table, REVOKE(v.Tuple(a UInt64))"

# `j.c.d` is a separate JSON path, not a subcolumn of the path `j.c`.
reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $user; REVOKE SELECT(\`j.c\`) ON $t FROM $user"
check "GRANT table, REVOKE(j.c)"
reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $user; REVOKE SELECT(\`j.c.:\\\`Int64\\\`\`) ON $t FROM $user"
check "GRANT table, REVOKE(j.c.:Int64)"

# `k.a.:Tuple(b UInt64)` names the same typed path as `k.a`.
reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $user; REVOKE SELECT(\`k.a\`) ON $t FROM $user"
check "GRANT table, REVOKE(k.a)"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $user; REVOKE SELECT(\`k.a.:\\\`Tuple(b UInt64)\\\`\`) ON $t FROM $user"
check "GRANT table, REVOKE(k.a.:Tuple(b UInt64))"

# The keys, the elements of an array and the null map share the sizes or the null map with the revoked subcolumn.
reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $user; REVOKE SELECT(\`m.values\`) ON $t FROM $user"
check "GRANT table, REVOKE(m.values)"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $user; REVOKE SELECT(\`n.y\`) ON $t FROM $user"
check "GRANT table, REVOKE(n.y)"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $user; REVOKE SELECT(\`x.null\`) ON $t FROM $user"
check "GRANT table, REVOKE(x.null)"
probe "GRANT table, REVOKE(x.null)" "isNull|SELECT isNull(x) FROM t SETTINGS optimize_functions_to_subcolumns = 0"

# A revoked name that is no subcolumn (e.g. an element dropped by ALTER) may be any part of the column.
reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $user; REVOKE SELECT(\`p.no_such\`) ON $t FROM $user"
check "GRANT table, REVOKE(p.no_such)"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $user; REVOKE SELECT(\`p.a.secret\`) ON $t FROM $user; GRANT SELECT(\`p.a.secret\`) ON $t TO $user"
check "GRANT table, REVOKE(p.a.secret), GRANT(p.a.secret)"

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

# Storages that cannot read subcolumns read the whole column.
for table in t_stripelog t_join; do
    reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $db.$table TO $user; REVOKE SELECT(\`p.a.secret\`) ON $db.$table FROM $user"
    probe "$table GRANT table, REVOKE(p.a.secret)" \
        "p|SELECT p FROM $table" "p.a.secret|SELECT p.a.secret FROM $table" "p.a.visible|SELECT p.a.visible FROM $table"
done

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $user; REVOKE SELECT(\`p.a.secret\`) ON $t FROM $user; GRANT SELECT ON $db.t_merge TO $user"
probe "t_merge, GRANT table, REVOKE(p.a.secret) on t" "p|SELECT p FROM t_merge" "p.outside|SELECT p.outside FROM t_merge"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT(p) ON $t TO $user; GRANT SELECT ON $db.t_merge TO $user"
probe "t_merge, GRANT(p) on t" "p|SELECT p FROM t_merge"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $db.t_set TO $user; REVOKE SELECT(\`p.a\`) ON $db.t_set FROM $user"
probe "t_set, GRANT table, REVOKE(p.a)" "IN|SELECT (1, 2) IN t_set"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $user; REVOKE SELECT(\`p.a.secret\`) ON $t FROM $user"
probe "t, GRANT table, REVOKE(p.a.secret)" "mergeTreeCodecBlockCounts|SELECT count() FROM mergeTreeCodecBlockCounts(currentDatabase(), t)"

reset; $CLICKHOUSE_CLIENT -q "GRANT SELECT ON $t TO $user; GRANT SELECT ON $db.t_view TO $user; REVOKE SELECT(\`p.a.secret\`) ON $db.t_view FROM $user"
probe "t_view, GRANT table, REVOKE(p.a.secret)" \
    "inlined|SELECT p FROM t_view SETTINGS analyzer_inline_views = 1" "not inlined|SELECT p FROM t_view SETTINGS analyzer_inline_views = 0"

# A revoke on a part of a granted column could not be stored, so it is refused.
reset; run_grant "GRANT SELECT(p) ON $t TO $user"
run_grant "REVOKE SELECT(\`p.a.secret\`) ON $t FROM $user"
run_grant "REVOKE SELECT(\`p.a\`) ON $t FROM $user"
run_grant "REVOKE GRANT OPTION FOR SELECT(\`p.a.secret\`) ON $t FROM $user"
run_grant "REVOKE SELECT(p, \`p.a.secret\`) ON $t FROM $user"
reset; run_grant "GRANT SELECT(\`p.a\`) ON $t TO $user"
run_grant "REVOKE SELECT(\`p.a.secret\`) ON $t FROM $user"
reset; run_grant "GRANT SELECT(\`p.a.secret\`) ON $t TO $user"
run_grant "REVOKE SELECT(\`p.a.secret\`) ON $t FROM $user"
reset; run_grant "GRANT SELECT(a) ON $db.t_dot TO $user"
run_grant "REVOKE SELECT(\`a.b\`) ON $db.t_dot FROM $user"
reset; run_grant "GRANT SELECT(a, \`a.c.d\`) ON $db.t_dot TO $user"
run_grant "REVOKE SELECT(\`a.c.d\`) ON $db.t_dot FROM $user"
reset; run_grant "GRANT SELECT(\`a.c\`) ON $db.t_dot TO $user"
run_grant "REVOKE SELECT(\`a.c.d\`) ON $db.t_dot FROM $user"
reset; run_grant "GRANT SELECT(\`j.c\`, \`j.c.d\`) ON $t TO $user"
run_grant "REVOKE SELECT(\`j.c.d\`) ON $t FROM $user"
reset; run_grant "GRANT SELECT(\`j.^\\\`c\\\`\`) ON $t TO $user"
probe "GRANT(j.^c)" "j.^c|SELECT j.^c FROM t"
run_grant "REVOKE SELECT(\`j.c.d\`) ON $t FROM $user"
reset; run_grant "GRANT SELECT(\`j.c\`) ON $t TO $user"
run_grant "REVOKE SELECT(\`j.c.:\\\`Int64\\\`\`) ON $t FROM $user"
reset; run_grant "GRANT SELECT(\`k.a.:\\\`Tuple(b UInt64)\\\`\`) ON $t TO $user"
run_grant "REVOKE SELECT(\`k.a.b\`) ON $t FROM $user"
reset; run_grant "GRANT SELECT(\`n.x\`) ON $t TO $user"
run_grant "REVOKE SELECT(\`n.y\`) ON $t FROM $user"
reset; run_grant "GRANT SELECT(\`p.a.visible\`) ON $t TO $user"
run_grant "REVOKE SELECT(\`p.a.secret\`) ON $t FROM $user"

# A user without the grant option revokes only what the grantee has: nothing else is checked or named.
reset; run_grant "GRANT SELECT(p) ON $t TO $user"
run_revoke_as_observer "REVOKE SELECT(\`p.a.secret\`) ON $t FROM $user"
reset; run_grant "GRANT SELECT(\`n.x\`) ON $t TO $user"
run_revoke_as_observer "REVOKE SELECT(\`n.y\`) ON $t FROM $user"
reset; run_grant "GRANT SELECT(\`p.a.secret\`) ON $t TO $user"
run_revoke_as_observer "REVOKE SELECT(\`p.a.secret\`) ON $t FROM $user"

$CLICKHOUSE_CLIENT -q "
DROP USER $user;
DROP USER $observer;
DROP ROLE $role;
DROP VIEW t_view;
DROP TABLE t_merge;
DROP TABLE t;
DROP TABLE t_stripelog;
DROP TABLE t_join;
DROP TABLE t_set;
DROP TABLE t_dot;
"
