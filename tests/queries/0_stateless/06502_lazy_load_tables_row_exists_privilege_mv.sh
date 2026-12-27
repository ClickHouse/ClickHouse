#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `ALTER TABLE mv UPDATE _row_exists = 0` is a delete and requires `ALTER DELETE` on the materialized view.
# In a database with `lazy_load_tables` the inner table of the view is a stand-in until it is loaded, which
# does not know the virtual columns of the engine, so the assignment used to be classified as a regular update.

DB="${CLICKHOUSE_DATABASE}_lazy"
user_upd="${CLICKHOUSE_DATABASE}_upd_06502"
user_del="${CLICKHOUSE_DATABASE}_del_06502"

$CLICKHOUSE_CLIENT --query "
DROP DATABASE IF EXISTS $DB SYNC;
DROP USER IF EXISTS $user_upd, $user_del;
CREATE DATABASE $DB ENGINE = Atomic SETTINGS lazy_load_tables = 1;

CREATE TABLE $DB.src (id UInt64) ENGINE = Null;
CREATE MATERIALIZED VIEW $DB.mv ENGINE = MergeTree ORDER BY id AS SELECT id FROM $DB.src;
INSERT INTO $DB.src VALUES (1), (2), (3);

CREATE USER $user_upd IDENTIFIED WITH plaintext_password BY 'password';
GRANT SELECT, ALTER UPDATE ON $DB.mv TO $user_upd;
CREATE USER $user_del IDENTIFIED WITH plaintext_password BY 'password';
GRANT SELECT, ALTER DELETE ON $DB.mv TO $user_del;
"

# Reloading the database installs the stand-ins, as a server restart does.
reattach() { $CLICKHOUSE_CLIENT --query "DETACH DATABASE $DB SYNC; ATTACH DATABASE $DB;"; }

run_as()
{
    local user=$1
    shift
    $CLICKHOUSE_CLIENT --user "$user" --password password --mutations_sync 2 --alter_update_mode heavy --query "$*" 2>&1 \
        | grep -o -m1 "ACCESS_DENIED" || echo "OK"
}

echo "--- only ALTER UPDATE"
reattach
run_as "$user_upd" "ALTER TABLE $DB.mv UPDATE _row_exists = 0 WHERE id = 1"
$CLICKHOUSE_CLIENT --query "SELECT id FROM $DB.mv ORDER BY id"

echo "--- only ALTER DELETE"
reattach
run_as "$user_del" "ALTER TABLE $DB.mv UPDATE _row_exists = 0 WHERE id = 2"
$CLICKHOUSE_CLIENT --query "SELECT id FROM $DB.mv ORDER BY id"

$CLICKHOUSE_CLIENT --query "
DROP USER $user_upd, $user_del;
DROP DATABASE $DB SYNC;
"
