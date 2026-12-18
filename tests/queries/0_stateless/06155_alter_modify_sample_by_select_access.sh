#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `SAMPLE ... OFFSET` filters rows by the sampling key, so `ALTER TABLE ... MODIFY SAMPLE BY` requires `SELECT` on the columns
# the new sampling expression reads.
# With `ON CLUSTER` the hosts may apply the statement without the user, so it needs `SELECT` on the whole table.

db="${CLICKHOUSE_DATABASE}"
db_atomic="${CLICKHOUSE_DATABASE}_atomic"
u_cols="u_cols_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_revoke="u_revoke_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_all="u_all_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_cl="u_cl_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_id="u_id_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_cl_all="u_cl_all_${CLICKHOUSE_TEST_UNIQUE_NAME}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "
        DROP DATABASE IF EXISTS $db_atomic SYNC;
        DROP USER IF EXISTS $u_cols, $u_revoke, $u_all, $u_cl, $u_id, $u_cl_all;"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m -q "
    CREATE TABLE $db.t (id UInt64, public String, secret UInt32, tup Tuple(a UInt32, b UInt32))
    ENGINE = MergeTree ORDER BY (id, secret, intHash32(secret), tup.a);
    INSERT INTO $db.t VALUES (1, 'visible', 2781081979, (1, 2));

    CREATE DATABASE $db_atomic ENGINE = Atomic;
    CREATE TABLE $db_atomic.t2 (id UInt64, public String, secret UInt32, tup Tuple(a UInt32, b UInt32))
    ENGINE = MergeTree ORDER BY (id, secret, intHash32(secret), tup.a);
    SET allow_experimental_alias_table_engine = 1;
    CREATE TABLE $db_atomic.t_alias ENGINE = Alias('$db_atomic', 't2');

    CREATE USER $u_cols, $u_revoke, $u_all, $u_cl, $u_id, $u_cl_all;
    GRANT SELECT(id, public, tup), ALTER SAMPLE BY ON $db.t TO $u_cols;
    GRANT SELECT, ALTER SAMPLE BY ON $db.t TO $u_revoke;
    REVOKE SELECT(secret) ON $db.t FROM $u_revoke;
    GRANT SELECT, ALTER SAMPLE BY ON $db.t TO $u_all;
    GRANT SELECT(id), SHOW COLUMNS, ALTER SAMPLE BY ON $db.t TO $u_id;
    GRANT SELECT(id, public, tup), ALTER SAMPLE BY ON $db_atomic.t2 TO $u_cl;
    GRANT SELECT(id), ALTER SAMPLE BY ON $db_atomic.t_absent TO $u_cl;
    GRANT SELECT, ALTER SAMPLE BY ON $db_atomic.t2 TO $u_cl_all;
    GRANT CLUSTER ON *.* TO $u_cl, $u_cl_all;
    -- An access error names only the columns the user may see.
    GRANT SHOW COLUMNS ON $db.t TO $u_cols, $u_revoke;
    GRANT SHOW COLUMNS ON $db_atomic.t2 TO $u_cl;"

# Prints `OK`, the missing grant, or the error code.
run()
{
    local label=$1 user=$2 query=$3
    local output
    if [ "$user" = "default" ]; then
        output=$(${CLICKHOUSE_CLIENT} -q "$query FORMAT Null" 2>&1)
    else
        output=$(${CLICKHOUSE_CLIENT} --user "$user" -q "$query FORMAT Null" 2>&1)
    fi
    if [ -z "$output" ]; then
        echo "$label: OK"
        return
    fi
    local grant
    grant=$(echo "$output" | grep -o -E "the grant [A-Z ]+(\([^)]*\))? ON" | head -n1 | sed 's/ ON$//')
    if [ -n "$grant" ]; then
        echo "$label: $grant"
    else
        echo "$label: $(echo "$output" | grep -o -E '\([A-Z_]+\)' | head -n1 | tr -d '()')"
    fi
}

run "column-level, key column" "$u_cols" "ALTER TABLE $db.t MODIFY SAMPLE BY secret"
run "column-level, expression" "$u_cols" "ALTER TABLE $db.t MODIFY SAMPLE BY intHash32(secret)"
run "column-level, qualified name" "$u_cols" "ALTER TABLE $db.t MODIFY SAMPLE BY t.secret"
run "column-level, subcolumn" "$u_cols" "ALTER TABLE $db.t MODIFY SAMPLE BY tup.a"
run "column-level, subcolumn of a denied column" "$u_id" "ALTER TABLE $db.t MODIFY SAMPLE BY tup.a"
run "column-level, granted column" "$u_cols" "ALTER TABLE $db.t MODIFY SAMPLE BY id"
run "column-level, remove" "$u_cols" "ALTER TABLE $db.t REMOVE SAMPLE BY"
run "revoked column" "$u_revoke" "ALTER TABLE $db.t MODIFY SAMPLE BY secret"
run "table-level" "$u_all" "ALTER TABLE $db.t MODIFY SAMPLE BY secret"
${CLICKHOUSE_CLIENT} -q "SELECT sampling_key FROM system.tables WHERE database = '$db' AND name = 't'"

run "on cluster, key column" "$u_cl" "ALTER TABLE $db_atomic.t2 ON CLUSTER test_shard_localhost MODIFY SAMPLE BY secret"
run "on cluster, granted column" "$u_cl" "ALTER TABLE $db_atomic.t2 ON CLUSTER test_shard_localhost MODIFY SAMPLE BY id"
run "on cluster, no local table" "$u_cl" "ALTER TABLE $db_atomic.t_absent ON CLUSTER test_shard_localhost MODIFY SAMPLE BY id"
run "on cluster, table-level" "$u_cl_all" "ALTER TABLE $db_atomic.t2 ON CLUSTER test_shard_localhost MODIFY SAMPLE BY secret"

run "alias, modify" "default" "ALTER TABLE $db_atomic.t_alias MODIFY SAMPLE BY id"
run "alias, remove" "default" "ALTER TABLE $db_atomic.t_alias REMOVE SAMPLE BY"
