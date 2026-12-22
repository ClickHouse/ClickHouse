#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

# Cross-type Map subcolumn reads through Buffer and MaterializedView expand to reading
# the owning Map column from the target table; SELECT ACL checks must authorize the
# owning column, not just the narrower wrapper-typed subcolumn name.

user="user_06343_${CLICKHOUSE_DATABASE}"
definer="definer_06343_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "
        DROP TABLE IF EXISTS t_acl_buf;
        DROP VIEW IF EXISTS t_acl_mv;
        DROP TABLE IF EXISTS t_acl_src;
        DROP USER IF EXISTS ${user}, ${definer};
    " >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE t_acl_src (id UInt8, m Map(String, UInt8)) ENGINE = MergeTree ORDER BY id;
    INSERT INTO t_acl_src VALUES (1, {'01': 77, '1': 11});

    CREATE TABLE t_acl_buf (id UInt8, m Map(UInt32, UInt8))
    ENGINE = Buffer(currentDatabase(), t_acl_src, 1, 10000, 10000, 1000000, 1000000, 10000000, 10000000);

    CREATE USER ${user} NOT IDENTIFIED;
    CREATE USER ${definer} NOT IDENTIFIED;

    CREATE MATERIALIZED VIEW t_acl_mv TO t_acl_src
    (id UInt8, m Map(UInt32, UInt8))
    DEFINER = ${definer} SQL SECURITY DEFINER
    AS SELECT toUInt8(0) AS id, CAST(map(), 'Map(UInt32, UInt8)') AS m;

    -- Narrow grant on only m.key_1 (NOT full m or m.key_01):
    GRANT SELECT(id, \`m.key_1\`) ON ${CLICKHOUSE_DATABASE}.t_acl_src TO ${user};
    GRANT SELECT(id, \`m.key_1\`) ON ${CLICKHOUSE_DATABASE}.t_acl_buf TO ${user};

    GRANT SELECT(id, \`m.key_1\`) ON ${CLICKHOUSE_DATABASE}.t_acl_src TO ${definer};
    GRANT SELECT(id, \`m.key_1\`) ON ${CLICKHOUSE_DATABASE}.t_acl_mv TO ${user};
"

run_as()
{
    local u="$1"
    local q="$2"
    local out
    if out=$(${CLICKHOUSE_CLIENT} --user "$u" -q "$q" 2>&1); then
        echo "OK: ${out}"
    elif grep -q "ACCESS_DENIED" <<< "$out"; then
        echo "ACCESS_DENIED"
    else
        echo "UNEXPECTED: ${out}"
    fi
}

echo "--- narrow grant on m.key_1 must NOT allow cross-type Buffer / MV read of m.key_01 ---"
run_as "${user}" "SELECT id, m.key_1 FROM t_acl_buf SETTINGS optimize_functions_to_subcolumns = 0"
run_as "${user}" "SELECT id, m.key_1 FROM t_acl_mv SETTINGS optimize_functions_to_subcolumns = 0"

echo "--- granting SELECT(m) on target authorizes the owning column read ---"
${CLICKHOUSE_CLIENT} -q "
    GRANT SELECT(m) ON ${CLICKHOUSE_DATABASE}.t_acl_src TO ${user};
    GRANT SELECT(m) ON ${CLICKHOUSE_DATABASE}.t_acl_src TO ${definer};
"
run_as "${user}" "SELECT id, m.key_1 FROM t_acl_buf ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0"
run_as "${user}" "SELECT id, m.key_1 FROM t_acl_mv ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0"
