#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `MODIFY SAMPLE BY` requires `SELECT` only on the columns of the key, also while a lazily loaded table is not loaded yet.

db="${CLICKHOUSE_DATABASE}_lazy"
user="user_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --multiquery --query "
DROP DATABASE IF EXISTS $db;
DROP USER IF EXISTS $user;
CREATE DATABASE $db ENGINE = Atomic SETTINGS lazy_load_tables = 1;
CREATE TABLE $db.t (id UInt64, secret String) ENGINE = MergeTree ORDER BY id;
CREATE USER $user IDENTIFIED WITH no_password;
GRANT ALTER SAMPLE BY, SELECT(id) ON $db.t TO $user;
DETACH DATABASE $db SYNC;
ATTACH DATABASE $db;
SELECT 'loaded before', is_loaded FROM system.tables WHERE database = '$db' AND name = 't';
"

# The key reads `secret`, on which the user has no `SELECT`: denied without loading the table.
$CLICKHOUSE_CLIENT --user "$user" --query "ALTER TABLE $db.t MODIFY SAMPLE BY secret" 2>&1 | grep -o -m1 "ACCESS_DENIED"
$CLICKHOUSE_CLIENT --query "SELECT 'loaded after denied', is_loaded FROM system.tables WHERE database = '$db' AND name = 't'"
$CLICKHOUSE_CLIENT --user "$user" --query "ALTER TABLE $db.t MODIFY SAMPLE BY id" && echo "allowed"

$CLICKHOUSE_CLIENT --multiquery --query "
SELECT 'loaded after', is_loaded FROM system.tables WHERE database = '$db' AND name = 't';
DROP DATABASE $db;
DROP USER $user;
"
