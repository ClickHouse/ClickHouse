#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Depends on S3 and Iceberg

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The `PARTITION BY` and `ORDER BY` of an object storage table are checked against the grants of the user who creates it.

db=$CLICKHOUSE_DATABASE
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
url="http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}"
iceberg_path="${CLICKHOUSE_USER_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
dict_value="dictGet('$db.dict', 'val'"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS $user; DROP DICTIONARY IF EXISTS default.dict_$db"
    rm -rf "${iceberg_path:?}"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE secret (id UInt64, val String) ENGINE = Memory;
    INSERT INTO secret VALUES (1, 'canary_1'), (2, 'canary_2');
    CREATE DICTIONARY dict (id UInt64, val String) PRIMARY KEY id
        SOURCE(CLICKHOUSE(DB '$db' TABLE 'secret')) LAYOUT(FLAT()) LIFETIME(0);
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, DROP TABLE, INSERT, SELECT ON $db.* TO $user;
    REVOKE SELECT ON $db.secret FROM $user;
    GRANT TABLE ENGINE ON S3, TABLE ENGINE ON IcebergLocal TO $user;
    GRANT READ, WRITE ON S3 TO $user;
    GRANT READ, WRITE ON FILE TO $user;
"

function run_as_user()
{
    $CLICKHOUSE_CLIENT --user "$user" --password "" -q "$1" 2>&1 | grep -oE "ACCESS_DENIED|BAD_ARGUMENTS|CANNOT_PARSE_TEXT|canary_[0-9]" | sort -u
}

echo "constant key"
run_as_user "CREATE TABLE t_const (id UInt64) ENGINE = S3('$url/const_{_partition_id}.csv', NOSIGN, 'CSV')
    PARTITION BY toUInt64($dict_value, toUInt64(1)))"

echo "constant key, no columns"
run_as_user "CREATE TABLE t_no_columns ENGINE = S3('$url/no_columns_{_partition_id}.csv', NOSIGN, 'CSV')
    PARTITION BY toUInt64($dict_value, toUInt64(1)))"

echo "constant key, hive"
run_as_user "CREATE TABLE t_hive (id UInt64) ENGINE = S3('$url/hive', NOSIGN, format = 'CSV', partition_strategy = 'hive')
    PARTITION BY toUInt64($dict_value, toUInt64(1)))"

echo "key of a column"
run_as_user "CREATE TABLE t_column (id UInt64) ENGINE = S3('$url/column_{_partition_id}.csv', NOSIGN, 'CSV')
    PARTITION BY $dict_value, id)"

echo "full ATTACH"
run_as_user "ATTACH TABLE t_attach UUID '$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")' (id UInt64)
    ENGINE = S3('$url/attach_{_partition_id}.csv', NOSIGN, 'CSV') PARTITION BY $dict_value, id)"

echo "Iceberg sorting key"
run_as_user "CREATE TABLE t_iceberg (id Int64) ENGINE = IcebergLocal('$iceberg_path/')
    ORDER BY toUInt64($dict_value, toUInt64(1)))"

# The key is evaluated later without the user and with the default database of the server.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE public (id UInt64, val String) ENGINE = Memory;
    INSERT INTO public VALUES (1, '7');
    CREATE DICTIONARY allowed (id UInt64, val String) PRIMARY KEY id
        SOURCE(CLICKHOUSE(DB '$db' TABLE 'public')) LAYOUT(FLAT()) LIFETIME(0);
    CREATE DICTIONARY default.dict_$db (id UInt64, val String) PRIMARY KEY id
        SOURCE(CLICKHOUSE(DB '$db' TABLE 'secret')) LAYOUT(FLAT()) LIFETIME(0);
    CREATE DICTIONARY dict_$db (id UInt64, val String) PRIMARY KEY id
        SOURCE(CLICKHOUSE(DB '$db' TABLE 'public')) LAYOUT(FLAT()) LIFETIME(0);
    GRANT dictGet ON $db.allowed TO $user;
    GRANT dictGet ON $db.dict_$db TO $user;
"

function check_key()
{
    run_as_user "CREATE TABLE t_key (id UInt64) ENGINE = S3('$url/key_{_partition_id}.csv', NOSIGN, 'CSV') PARTITION BY $1"
    run_as_user "CREATE TABLE t_key (id Int64) ENGINE = IcebergLocal('$iceberg_path/') ORDER BY $1"
}

echo "unqualified name"
check_key "toUInt64(dictGet('dict_$db', 'val', toUInt64(1)))"

echo "name that depends on the context"
check_key "toUInt64(dictGet(if(currentUser() = '$user', '$db.allowed', '$db.dict'), 'val', toUInt64(1)))"

echo "branch that depends on the context"
check_key "if(currentUser() = '$user', 1, toUInt64($dict_value, toUInt64(1))))"
check_key "multiIf(currentUser() = '$user', 1, toUInt64($dict_value, toUInt64(1))))"
check_key "arraySum(arrayMap(x -> if(currentUser() = '$user', 1, toUInt64($dict_value, x))), [toUInt64(1)]))"

echo "tables created without the grant"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = '$db' AND name LIKE 't\_%'"

echo "with the grant"
$CLICKHOUSE_CLIENT -q "GRANT dictGet ON $db.dict TO $user"
$CLICKHOUSE_CLIENT --user "$user" --password "" -q "
    CREATE TABLE t_column (id UInt64) ENGINE = S3('$url/column_{_partition_id}.csv', NOSIGN, 'CSV')
        PARTITION BY $dict_value, id);
    INSERT INTO t_column SETTINGS s3_truncate_on_insert = 1 VALUES (1), (2);
    SELECT _file, id FROM s3('$url/column_*.csv', NOSIGN, 'CSV', 'id UInt64') ORDER BY id;
"

echo "allowed branches"
$CLICKHOUSE_CLIENT --user "$user" --password "" -q "
    CREATE TABLE t_branches (id UInt64) ENGINE = S3('$url/branches_{_partition_id}.csv', NOSIGN, 'CSV')
        PARTITION BY if(id = 1, 'one', $dict_value, id));
    INSERT INTO t_branches SETTINGS s3_truncate_on_insert = 1 VALUES (1), (2);
    SELECT _file, id FROM s3('$url/branches_*.csv', NOSIGN, 'CSV', 'id UInt64') ORDER BY id;
"

echo "stored definition loads without the grant"
$CLICKHOUSE_CLIENT -q "REVOKE dictGet ON $db.dict FROM $user"
$CLICKHOUSE_CLIENT --user "$user" --password "" -q "
    DETACH TABLE t_column;
    ATTACH TABLE t_column;
    EXISTS TABLE t_column;
"
