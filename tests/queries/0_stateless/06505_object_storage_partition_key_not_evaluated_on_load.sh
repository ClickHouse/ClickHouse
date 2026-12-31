#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Depends on S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The partition key is evaluated for the user who inserts, and not when the table is loaded without this user.
# `ATTACH DATABASE` loads the tables in the same way as the start of the server.

db="${CLICKHOUSE_DATABASE}_load"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
url="http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}"
key="dictGet('$db.dict', 'val', toUInt64(1))"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS $user; DROP DATABASE IF EXISTS $db SYNC"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE $db ENGINE = Atomic;
    CREATE TABLE $db.secret (id UInt64, val String) ENGINE = MergeTree ORDER BY id;
    INSERT INTO $db.secret VALUES (1, '7');
    CREATE DICTIONARY $db.dict (id UInt64, val String) PRIMARY KEY id
        SOURCE(CLICKHOUSE(DB '$db' TABLE 'secret')) LAYOUT(FLAT()) LIFETIME(0);
    CREATE USER $user IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, INSERT, SELECT ON $db.* TO $user;
    REVOKE SELECT ON $db.secret FROM $user;
    GRANT dictGet ON $db.dict TO $user;
    GRANT TABLE ENGINE ON S3 TO $user;
    GRANT READ, WRITE ON S3 TO $user;
"

$CLICKHOUSE_CLIENT --user "$user" --password "" -q "
    CREATE TABLE $db.t_key (id UInt64) ENGINE = S3('$url/key_{_partition_id}.csv', NOSIGN, 'CSV') PARTITION BY $key;
    CREATE TABLE $db.t_error (id UInt64) ENGINE = S3('$url/error_{_partition_id}.csv', NOSIGN, 'CSV') PARTITION BY toUInt64($key);
    CREATE TABLE $db.t_columns (id UInt64, s String, v UInt64) ENGINE = S3('$url/columns_{_partition_id}.csv', NOSIGN, 'CSV')
        PARTITION BY (id % 2, lower(s));
    CREATE TABLE $db.t_hive (id UInt64, s String, v UInt64) ENGINE = S3('$url/hive', NOSIGN, format = 'CSV', partition_strategy = 'hive')
        PARTITION BY (id, s);
"

function set_value()
{
    $CLICKHOUSE_CLIENT -q "
        TRUNCATE TABLE $db.secret;
        INSERT INTO $db.secret VALUES (1, '$1');
        SYSTEM RELOAD DICTIONARY $db.dict"
}

function show_keys()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT table, name FROM system.columns
        WHERE database = '$db' AND table LIKE 't\_%' AND is_in_partition_key ORDER BY table, name"
}

echo "columns of the keys"
show_keys

# With this value, the evaluation of the key of `t_error` fails.
set_value canary
$CLICKHOUSE_CLIENT -q "DETACH DATABASE $db; ATTACH DATABASE $db"

echo "columns of the keys after the load"
show_keys

echo "insert without the grant after the load"
$CLICKHOUSE_CLIENT -q "REVOKE dictGet ON $db.dict FROM $user"
$CLICKHOUSE_CLIENT --user "$user" --password "" -q "INSERT INTO $db.t_error SETTINGS async_insert = 0 VALUES (1)" 2>&1 | grep -oE "ACCESS_DENIED|CANNOT_PARSE_TEXT" | sort -u
$CLICKHOUSE_CLIENT -q "GRANT dictGet ON $db.dict TO $user"

echo "insert after the load"
set_value 7
$CLICKHOUSE_CLIENT --user "$user" --password "" -q "
    INSERT INTO $db.t_key SETTINGS s3_truncate_on_insert = 1 VALUES (1);
    INSERT INTO $db.t_error SETTINGS s3_truncate_on_insert = 1 VALUES (1);
    INSERT INTO $db.t_columns SETTINGS s3_truncate_on_insert = 1 VALUES (3, 'A', 10);
    INSERT INTO $db.t_hive VALUES (3, 'A', 10);
    SELECT _file, id FROM s3('$url/key_*.csv', NOSIGN, 'CSV', 'id UInt64');
    SELECT _file, id FROM s3('$url/error_*.csv', NOSIGN, 'CSV', 'id UInt64');
    SELECT _file, * FROM s3('$url/columns_*.csv', NOSIGN, 'CSV', 'id UInt64, s String, v UInt64');
    SELECT * FROM $db.t_hive;
    SELECT DISTINCT extract(_path, 'hive/(.*)/') FROM $db.t_hive;
"
