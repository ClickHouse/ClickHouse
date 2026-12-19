#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: re-attaches an Atomic database with lazy_load_tables.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The author of a row policy needs SELECT on a virtual column of a table that is not loaded yet.

db="${CLICKHOUSE_DATABASE}_lazy"
user="u_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP ROW POLICY IF EXISTS p_value, p_part ON ${db}.t"
    ${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS ${user}"
    ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${db}"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} --multiquery --query "
    CREATE DATABASE ${db} ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    CREATE TABLE ${db}.t (id UInt64, secret String) ENGINE = MergeTree PARTITION BY secret ORDER BY id;
    INSERT INTO ${db}.t VALUES (1, 'tok-ALICE'), (2, 'tok-BOB');
    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT SELECT(id) ON ${db}.t TO ${user};
    GRANT CREATE ROW POLICY ON ${db}.* TO ${user};
"

# Prints the output and OK, or the name of the error.
run()
{
    local as="$1"
    local out
    if out=$(${CLICKHOUSE_CLIENT} --user "${as}" --query "$2" 2>&1); then
        [ -n "$out" ] && echo "$out"
        echo OK
    else
        echo "$out" | grep -oE '\([A-Z][A-Z_]+\)' | tail -n1
    fi
}
stored() { ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM system.row_policies WHERE database = '${db}' AND short_name = '$1'"; }

reattach()
{
    ${CLICKHOUSE_CLIENT} --query "DETACH DATABASE ${db}"
    ${CLICKHOUSE_CLIENT} --query "ATTACH DATABASE ${db}"
    ${CLICKHOUSE_CLIENT} --query "SELECT engine FROM system.tables WHERE database = '${db}' AND name = 't'"
}

reattach
run "${user}" "CREATE ROW POLICY p_value ON ${db}.t USING position(toString(_partition_value), 'tok-A') > 0 TO ${user}"
stored p_value

reattach
run "${user}" "CREATE ROW POLICY p_part ON ${db}.t USING _part != '' TO ${user}"
stored p_part

run "${user}" "SELECT _partition_value FROM ${db}.t"

${CLICKHOUSE_CLIENT} --query "GRANT SELECT(_part) ON ${db}.t TO ${user}"
reattach
run "${user}" "CREATE ROW POLICY p_part ON ${db}.t USING _part != '' TO ${user}"
run "${user}" "SELECT id FROM ${db}.t ORDER BY id"
