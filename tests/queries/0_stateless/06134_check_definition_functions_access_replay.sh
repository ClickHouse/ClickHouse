#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-fasttest
# zookeeper: a `Replicated` database.
# no-parallel: `SYSTEM DROP DATABASE REPLICA ... WITH TABLES` reads the metadata of every database of the server.
# no-fasttest: creates a `Replicated` database.

# A table definition rebuilt from stored metadata is not checked against the user (see 05447 for the check).
# `SYSTEM DROP DATABASE REPLICA ... WITH TABLES` recreates the tables stored in Keeper. The replica `s1|r9` is a stub
# without a database. `demangle` requires the `INTROSPECTION` privilege.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_DATABASE}"
db="${CLICKHOUSE_DATABASE}"
path="/test/${CLICKHOUSE_DATABASE}/rdb"

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $user;
    CREATE USER $user;
    GRANT SYSTEM DROP REPLICA, CREATE TABLE ON *.* TO $user;
    GRANT TABLE ENGINE ON * TO $user;
"
$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${db}_rdb ENGINE = Replicated('$path', 's1', 'r1')"
$CLICKHOUSE_CLIENT --distributed_ddl_output_mode=none -q "CREATE TABLE ${db}_rdb.t (s String) ENGINE = ReplicatedMergeTree ORDER BY demangle(s)"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO system.zookeeper (name, path, value) SETTINGS async_insert = 0 VALUES ('log_ptr', '$path/replicas/s1|r9', '0');
    DROP DATABASE ${db}_rdb SYNC;
"

$CLICKHOUSE_CLIENT --user "$user" -q "SYSTEM DROP DATABASE REPLICA 's1|r9' FROM ZKPATH '$path' WITH TABLES" && echo 'OK'

$CLICKHOUSE_CLIENT -q "DROP USER $user"
