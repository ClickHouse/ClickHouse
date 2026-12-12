#!/usr/bin/env bash
# Typo hints and the COLUMNS matcher error must not name columns the user can neither select nor show.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_DATABASE}"
user_show="user_show_${CLICKHOUSE_DATABASE}"
user_alias="user_alias_${CLICKHOUSE_DATABASE}"
user_ddl="user_ddl_${CLICKHOUSE_DATABASE}"
user_mix1="user_mix1_${CLICKHOUSE_DATABASE}"
user_mix2="user_mix2_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --multiquery --query "
    DROP USER IF EXISTS ${user}, ${user_show}, ${user_alias}, ${user_ddl}, ${user_mix1}, ${user_mix2};
    CREATE TABLE t (public_id UInt32, secret_salary Decimal(18, 2), secret_kind Enum8('alpha' = 1, 'beta' = 2), secret_tup Tuple(elem_a String, elem_b UInt8)) ENGINE = MergeTree ORDER BY public_id;
    INSERT INTO t VALUES (1, 4242.42, 'beta', ('AAA', 7));
    CREATE TABLE m (public_id UInt32, secret_salary Decimal(18, 2), secret_kind Enum8('alpha' = 1, 'beta' = 2)) ENGINE = Memory;
    CREATE USER ${user};
    GRANT SELECT(public_id) ON ${CLICKHOUSE_DATABASE}.t TO ${user};
    GRANT SELECT(public_id) ON ${CLICKHOUSE_DATABASE}.m TO ${user};
    CREATE USER ${user_show};
    GRANT SELECT(public_id), SHOW COLUMNS(secret_salary) ON ${CLICKHOUSE_DATABASE}.t TO ${user_show};
    CREATE TABLE t_alias ENGINE = Alias('t');
    CREATE USER ${user_alias};
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_alias TO ${user_alias};
    GRANT SELECT(public_id) ON ${CLICKHOUSE_DATABASE}.t TO ${user_alias};
    CREATE USER ${user_mix1};
    GRANT SELECT(\`secret_tup.elem_a\`) ON ${CLICKHOUSE_DATABASE}.t_alias TO ${user_mix1};
    GRANT SELECT(secret_tup) ON ${CLICKHOUSE_DATABASE}.t TO ${user_mix1};
    CREATE USER ${user_mix2};
    GRANT SELECT(secret_tup) ON ${CLICKHOUSE_DATABASE}.t_alias TO ${user_mix2};
    GRANT SELECT(\`secret_tup.elem_a\`) ON ${CLICKHOUSE_DATABASE}.t TO ${user_mix2};
    CREATE USER ${user_ddl};
    GRANT ALTER ADD COLUMN ON ${CLICKHOUSE_DATABASE}.t TO ${user_ddl};
"

# The error code, the hidden names the output mentions, and whether a hint is offered. An empty user is the test's own.
probe()
{
    local output
    output=$(${CLICKHOUSE_CLIENT} ${1:+--user="$1"} --query "$2" 2>&1)
    echo "$(grep -o -m1 -E 'UNKNOWN_IDENTIFIER|ACCESS_DENIED' <<< "${output}")" \
        "leaked=[$(grep -o -E 'secret_salary|secret_kind|elem_a|elem_b' <<< "${output}" | sort -u | paste -sd, -)]" \
        "hinted=$(grep -c -m1 'Maybe you meant' <<< "${output}")"
}

echo "-- a column the user cannot see is not suggested"
probe "${user}" "SELECT secret_salar FROM t"
probe "${user}" "SELECT public_id FROM t WHERE secret_salar > 0"
probe "${user}" "SELECT x.secret_salar FROM t AS x"
# Whether the visible `public_id` is hinted here depends on the length of the database name, so only the leak is checked.
probe "${user}" "SELECT ${CLICKHOUSE_DATABASE}.t.secret_salar FROM t" | cut -d' ' -f1,2
probe "${user}" "SELECT secret_kin FROM t"
probe "${user}" "SELECT secret_tup.elemb FROM t"
echo "-- the COLUMNS matcher error does not list the columns of the table"
probe "${user}" "SELECT COLUMNS(no_such_column) FROM m"
probe "${user}" "SELECT COLUMNS(public_id, no_such_column) FROM m"
${CLICKHOUSE_CLIENT} --user "${user}" --query "SELECT COLUMNS(no_such_column) FROM m" 2>&1 \
    | grep -c -m1 -F "inside COLUMNS matcher. In scope SELECT COLUMNS(no_such_column) FROM m"
echo "-- a column the user can see, or a subquery column, is still suggested"
probe "${user}" "SELECT public_i FROM t"
probe "${user}" "SELECT x.pub FROM (SELECT public_id AS pubx FROM t) AS x"
echo "-- through an Alias, a column hidden on its target is not suggested"
probe "${user_alias}" "SELECT secret_salar FROM t_alias"
probe "${user_alias}" "SELECT public_i FROM t_alias"
echo "-- through an Alias, a subcolumn the user can read is suggested, whichever hop grants it by its exact name"
probe "${user_mix1}" "SELECT secret_tup.elem_ FROM t_alias"
probe "${user_mix2}" "SELECT secret_tup.elem_ FROM t_alias"
probe "${user_mix1}" "SELECT secret_tup.elemb FROM t_alias"
probe "${user_mix2}" "SELECT secret_tup.elemb FROM t_alias"
${CLICKHOUSE_CLIENT} --user "${user_mix1}" --query "SELECT secret_tup.elem_a FROM t_alias"
${CLICKHOUSE_CLIENT} --user "${user_mix2}" --query "SELECT secret_tup.elem_a FROM t_alias"
echo "-- a subcolumn granted by its exact name is suggested, its sibling is not"
probe "${user_mix2}" "SELECT secret_tup.elemb FROM t"
echo "-- SHOW COLUMNS on a column makes it suggested"
probe "${user_show}" "SELECT secret_salar FROM t"
echo "-- an internally built table keeps its hints"
probe "${user_ddl}" "ALTER TABLE t ADD COLUMN x UInt32 DEFAULT public_i" | cut -d' ' -f3
echo "-- a user with full access gets the hints"
probe "" "SELECT secret_salar FROM t"
probe "" "SELECT secret_tup.elemb FROM t"
echo "-- the columns the user sees in system.columns"
${CLICKHOUSE_CLIENT} --user "${user}" --query "SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 't' ORDER BY name"

${CLICKHOUSE_CLIENT} --multiquery --query "DROP TABLE t_alias; DROP TABLE t; DROP TABLE m; DROP USER ${user}, ${user_show}, ${user_alias}, ${user_ddl}, ${user_mix1}, ${user_mix2};"
