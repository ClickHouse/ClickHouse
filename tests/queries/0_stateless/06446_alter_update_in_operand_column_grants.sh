#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `ALTER TABLE t UPDATE ... WHERE 1 IN t.x` is authorized before the table is resolved, so when this host
# has no metadata for `t` the operand of `IN` must be checked as every name it can be read as: the host
# may hold a column `t` with a subcolumn `x`, so a column-level grant or revoke that names `t` or `t.x`
# itself is honoured. The operand's database part is the name of the altered table here, which makes its
# table part `x` a column of `t` that always needs SELECT; an operand qualified with any other database
# is only a table and contributes no column at all.
# Behaviour source: column-level grants, docs/en/sql-reference/statements/grant.md, and the comment of
# `filterColumnNamesWithoutMetadata` in src/Interpreters/getColumnsReadByExpressionsOverTable.cpp.
# The table `t` is never created, so a user who passes the access check fails afterwards on the operand
# it cannot resolve: UNKNOWN_DATABASE is the control for the ACCESS_DENIED cases.

db=${CLICKHOUSE_DATABASE}
u_none="u_none_$db"
u_first="u_first_$db"
u_full="u_full_$db"
u_part="u_part_$db"
u_other="u_other_$db"

# Every statement goes over HTTP, which runs each one as the user that its URL names.
q()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "$1"
}

# Each revoke leaves one column of `t` with an entry of its own, which is what makes a name count as
# read by the statement. `$u_none` keeps the plain grant on the whole table and has no such entry.
q "DROP USER IF EXISTS $u_none, $u_first, $u_full, $u_part, $u_other"
q "CREATE USER $u_none, $u_first, $u_full, $u_part, $u_other IDENTIFIED WITH no_password"
q "GRANT ALTER UPDATE, SELECT ON $db.t TO $u_none, $u_first, $u_full, $u_part, $u_other"
# The operand read as a table must be visible, otherwise it is denied as a table and the columns do not matter.
q "GRANT SHOW TABLES ON t.x TO $u_none, $u_first, $u_full, $u_part, $u_other"
q "GRANT SHOW TABLES ON ${db}_absent.x TO $u_part"
q "REVOKE SELECT(t) ON $db.t FROM $u_first"
q "REVOKE SELECT(\`t.x\`) ON $db.t FROM $u_full"
q "REVOKE SELECT(x) ON $db.t FROM $u_part"
q "REVOKE SELECT(other_column) ON $db.t FROM $u_other"

# The name of the error code of the statement, never its text.
alter_code()
{
    echo -n "$1 "
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=$2" -d "ALTER TABLE $db.t UPDATE a = 1 WHERE 1 IN $3" |
        grep -o -m1 -E 'ACCESS_DENIED|UNKNOWN_DATABASE'
}

alter_code no_column_entry           "$u_none"  "t.x"
alter_code revoked_first_part        "$u_first" "t.x"
alter_code revoked_full_name         "$u_full"  "t.x"
alter_code revoked_operand_table     "$u_part"  "t.x"
alter_code revoked_unrelated_column  "$u_other" "t.x"
alter_code operand_of_other_database "$u_part"  "${db}_absent.x"

q "DROP USER $u_none, $u_first, $u_full, $u_part, $u_other"
