#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: the grants are created on one replica and checked by logging in.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

u1="u1_${CLICKHOUSE_DATABASE}"
u2="u2_${CLICKHOUSE_DATABASE}"
ub="ub_${CLICKHOUSE_DATABASE}"
y1="y1_${CLICKHOUSE_DATABASE}"
y2="y2_${CLICKHOUSE_DATABASE}"
r1="r1_${CLICKHOUSE_DATABASE}"
r2="r2_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS $u1, $u2, $ub, $y1, $y2"
    ${CLICKHOUSE_CLIENT} -q "DROP ROLE IF EXISTS $r1, $r2"
}

# Runs the `SHOW GRANTS` output of $1 for $2: a stored user or role is loaded from the same statements.
replay_grants()
{
    ${CLICKHOUSE_CLIENT} -q "SHOW GRANTS FOR $1" \
        | sed -E "s/ (TO|FROM) $1( WITH GRANT OPTION)?\$/ \1 $2\2;/" \
        | ${CLICKHOUSE_CLIENT} --multiquery
}

show_grants()
{
    ${CLICKHOUSE_CLIENT} -q "SHOW GRANTS FOR $1" | sed "s/ $1\b/ $2/g"
}

cleanup

echo "--- a list keeps its grants"
${CLICKHOUSE_CLIENT} --multiquery -q "
    CREATE USER $u1, $u2, $ub;
    GRANT ALL ON *.* TO $u1 WITH GRANT OPTION;
    REVOKE SELECT ON *.* FROM $u1;"
replay_grants "$u1" "$u2"
[ "$(show_grants "$u1" u | sort)" == "$(show_grants "$u2" u | sort)" ] && echo 1 || echo 0

echo "--- the list becomes ALL again"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON *.* TO $u2 WITH GRANT OPTION"
show_grants "$u2" u2

echo "--- and can grant ALL"
${CLICKHOUSE_CLIENT} --user "$u2" -q "GRANT ALL ON *.* TO $ub" 2>&1 | grep -o -m1 'ACCESS_DENIED'
show_grants "$ub" ub

echo "--- a revoked SOURCES stays revoked"
${CLICKHOUSE_CLIENT} --multiquery -q "
    CREATE USER $y1, $y2;
    GRANT ALL ON *.* TO $y1;
    REVOKE SOURCES ON *.* FROM $y1;"
replay_grants "$y1" "$y2"
${CLICKHOUSE_CLIENT} -q "SELECT countIf(access_type IN ('READ', 'WRITE')), count() > 0 FROM system.grants WHERE user_name = '$y2'"

echo "--- a role"
${CLICKHOUSE_CLIENT} --multiquery -q "
    CREATE ROLE $r1, $r2;
    GRANT ALL ON *.* TO $r1;
    REVOKE SELECT ON *.* FROM $r1;"
replay_grants "$r1" "$r2"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON *.* TO $r2"
show_grants "$r2" r2

cleanup
