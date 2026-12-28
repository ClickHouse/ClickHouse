#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `UPDATE ... SET _row_exists = 0` is a delete and requires `ALTER DELETE`, not `ALTER UPDATE`. An `Alias`
# answers with the metadata of its target, and a target in a database with `lazy_load_tables` that has not
# been loaded yet does not know the virtual columns of the engine, so through the `Alias` the assignment
# used to be classified as a regular update on the first access after a reload.

DB="${CLICKHOUSE_DATABASE}_lazy"
user_del="${CLICKHOUSE_DATABASE}_del_05899"
user_upd="${CLICKHOUSE_DATABASE}_upd_05899"
user_none="${CLICKHOUSE_DATABASE}_none_05899"

$CLICKHOUSE_CLIENT --query "
DROP DATABASE IF EXISTS $DB SYNC;
DROP USER IF EXISTS $user_del, $user_upd, $user_none;
CREATE DATABASE $DB ENGINE = Atomic SETTINGS lazy_load_tables = 1;

CREATE TABLE $DB.t (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO $DB.t SELECT number, number FROM numbers(10);

-- The Alias of the Alias is created first, because an Alias of an existing Alias is refused.
CREATE TABLE alias_alias_t ENGINE = Alias(${CLICKHOUSE_DATABASE}, alias_t);
CREATE TABLE alias_t ENGINE = Alias($DB, t);

-- An Alias checks the whole \`ALTER\` group on its target, which contains privileges of the global level, so
-- it is granted globally, and only the privilege on the table of the query decides.
CREATE USER $user_del IDENTIFIED WITH plaintext_password BY 'password';
GRANT SELECT, ALTER ON *.* TO $user_del;
REVOKE ALTER UPDATE ON ${CLICKHOUSE_DATABASE}.alias_alias_t FROM $user_del;

CREATE USER $user_upd IDENTIFIED WITH plaintext_password BY 'password';
GRANT SELECT, ALTER ON *.* TO $user_upd;
REVOKE ALTER DELETE ON ${CLICKHOUSE_DATABASE}.alias_t FROM $user_upd;

-- Allowed to mutate the Alias, but not its target.
CREATE USER $user_none IDENTIFIED WITH plaintext_password BY 'password';
GRANT SELECT ON $DB.t TO $user_none;
GRANT SELECT, ALTER UPDATE ON ${CLICKHOUSE_DATABASE}.alias_t TO $user_none;
"

# Reloading the database installs the stand-in, as a server restart does.
reattach() { $CLICKHOUSE_CLIENT --query "DETACH DATABASE $DB; ATTACH DATABASE $DB;"; }

run_as()
{
    local user=$1
    shift
    $CLICKHOUSE_CLIENT --user "$user" --password password --enable_lightweight_update 1 --query "$*" 2>&1 \
        | grep -o -m1 "ACCESS_DENIED" || echo "OK"
}

echo "--- only ALTER UPDATE on the alias"
reattach
run_as "$user_upd" "UPDATE alias_t SET _row_exists = 0 WHERE id = 1"
run_as "$user_upd" "UPDATE alias_t SET v = 100 WHERE id = 2"

echo "--- only ALTER DELETE on an alias of the alias"
reattach
run_as "$user_del" "UPDATE alias_alias_t SET _row_exists = 0 WHERE id = 3"
run_as "$user_del" "UPDATE alias_alias_t SET v = 100 WHERE id = 4"

echo "--- no ALTER on the target"
reattach
run_as "$user_none" "UPDATE alias_t SET _row_exists = 0 WHERE id = 5"
run_as "$user_none" "UPDATE alias_t SET v = 100 WHERE id = 6"

$CLICKHOUSE_CLIENT --query "SELECT id, v FROM $DB.t WHERE id IN (1, 2, 3, 4, 5, 6) ORDER BY id"

$CLICKHOUSE_CLIENT --query "
DROP USER $user_del, $user_upd, $user_none;
DROP TABLE alias_alias_t;
DROP TABLE alias_t;
DROP DATABASE $DB SYNC;
"
