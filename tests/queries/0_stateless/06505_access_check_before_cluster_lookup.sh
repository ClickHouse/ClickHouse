#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database
# no-fasttest: `s3Cluster` is not in the fast test build
# no-replicated-database: without `enable_read_write_grants`, the replicated access storage drops the URL filter of a grant

# Without the needed privilege, a query that names a cluster gives the same error whether the cluster exists or not.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

known="test_shard_localhost"
missing="${CLICKHOUSE_DATABASE}_missing_cluster"
db="${CLICKHOUSE_DATABASE}_atomic"
rdb="${CLICKHOUSE_DATABASE}_replicated"
trace_id="00000000-0000-0000-0000-000000000001"

user_none="${CLICKHOUSE_DATABASE}_user_none"
user_collection="${CLICKHOUSE_DATABASE}_user_collection"
user_create="${CLICKHOUSE_DATABASE}_user_create"
user_remote="${CLICKHOUSE_DATABASE}_user_remote"
user_url="${CLICKHOUSE_DATABASE}_user_url"
user_drop="${CLICKHOUSE_DATABASE}_user_drop"
user_all="${CLICKHOUSE_DATABASE}_user_all"
users="$user_none, $user_collection, $user_create, $user_remote, $user_url, $user_drop, $user_all"

$CLICKHOUSE_CLIENT -q "
DROP USER IF EXISTS $users;
DROP DATABASE IF EXISTS $db;
DROP DATABASE IF EXISTS $rdb;

CREATE DATABASE $db ENGINE = Atomic;
CREATE TABLE $db.t (x UInt8) ENGINE = Memory;
CREATE DATABASE $rdb ENGINE = Replicated('/test/$CLICKHOUSE_DATABASE/rdb', 's1', 'r1');
CREATE TABLE $rdb.t (x UInt8) ENGINE = Memory SETTINGS distributed_ddl_output_mode = 'none';

CREATE USER $users;
GRANT NAMED COLLECTION ON * TO $user_collection;
GRANT CREATE TABLE ON $db.* TO $user_create;
GRANT TABLE ENGINE ON Memory TO $user_create;
GRANT SELECT ON system.opentelemetry_span_log TO $user_create;
GRANT WRITE ON REMOTE TO $user_remote;
GRANT CREATE TEMPORARY TABLE ON *.* TO $user_url;
GRANT READ ON URL('http://allowed.*') TO $user_url;
GRANT DROP TABLE ON $rdb.* TO $user_drop;
GRANT CLUSTER, CREATE TEMPORARY TABLE ON *.* TO $user_all;
GRANT READ, WRITE ON REMOTE TO $user_all;
GRANT READ ON FILE TO $user_all;
GRANT READ ON URL TO $user_all;
GRANT NAMED COLLECTION ON * TO $user_all;
GRANT TABLE ENGINE ON Remote TO $user_all;
GRANT CREATE TABLE, DROP TABLE, BACKUP ON $db.* TO $user_all;
GRANT SELECT ON system.one TO $user_all;
GRANT SELECT ON system.opentelemetry_span_log TO $user_all;
"

function run()
{
    $CLICKHOUSE_CURL -sS "$CLICKHOUSE_URL&user=$1&distributed_ddl_output_mode=none" -d "$2"
}

# Runs the query as the user with two names in the place of `@`, and compares the whole outputs without the names.
# Prints the grant that the error asks for.
function same_error()
{
    local user="$1" query="$2" name1="${3:-$known}" name2="${4:-$missing}"
    local output1 output2 grant
    output1=$(run "$user" "${query//@/$name1}")
    output2=$(run "$user" "${query//@/$name2}")
    output1="${output1//$name1/@}"
    output2="${output2//$name2/@}"

    query="${query//$db/db}"
    if [[ "$output1" == "$output2" && "$output1" == *"(ACCESS_DENIED)"* ]]
    then
        grant="${output1#*to have the grant }"
        echo "$query: ${grant%%. (*}"
    else
        echo "$query: UNEXPECTED"
        echo "$output1"
        echo "$output2"
    fi
}

function error_code()
{
    local query="${2//$db/db}"
    echo "${query//$missing/missing}: $(run "$1" "$2" | grep -o -m1 -E '\([A-Z_]+\)')"
}

echo "--- table functions, no privilege"
same_error "$user_none" "SELECT * FROM cluster(@, system.one)"
same_error "$user_none" "SELECT * FROM clusterAllReplicas(@, system.one)"
same_error "$user_none" "DESCRIBE TABLE cluster(@, system.one)"
same_error "$user_none" "INSERT INTO FUNCTION cluster(@, $db.t) VALUES (1)"
same_error "$user_none" "SELECT * FROM fileCluster(@, 'f', 'CSV', 'x UInt8')"
same_error "$user_none" "SELECT * FROM urlCluster(@, 'http://localhost/', 'CSV', 'x UInt8')"
same_error "$user_none" "SELECT * FROM s3Cluster(@, 'http://localhost/bucket/f', 'CSV', 'x UInt8')"
same_error "$user_none" "DESCRIBE TABLE fileCluster(@, 'f', 'CSV', 'x UInt8')"
same_error "$user_none" "SELECT * FROM cluster('test_cluster_two_shards', cluster(@, system.one))"
same_error "$user_none" "SELECT * FROM loop(cluster(@, system.one)) LIMIT 1"
same_error "$user_none" "SELECT * FROM viewIfPermitted(SELECT dummy FROM system.one ELSE cluster(@, system.one))"
same_error "$user_none" "SELECT * FROM traceView('$trace_id', 40, @)"
same_error "$user_none" "SELECT * FROM cluster(@, system.one)" "$rdb" "${rdb}_missing"
same_error "$user_none" "SELECT * FROM cluster('all_groups.@', system.one)" "$rdb" "${rdb}_missing"

echo "--- table functions, one of the needed privileges"
same_error "$user_remote" "INSERT INTO FUNCTION cluster(@, $db.t) VALUES (1)"
same_error "$user_collection" "SELECT * FROM remote(@, system.one)"
same_error "$user_create" "CREATE TABLE $db.t2 AS cluster(@, system.one)"
same_error "$user_create" "CREATE TABLE $db.t2 (dummy UInt8) AS cluster(@, system.one)"
same_error "$user_create" "SELECT * FROM traceView('$trace_id', 40, @)"
same_error "$user_url" "SELECT * FROM urlCluster(@, 'http://denied/', 'CSV', 'x UInt8')"

echo "--- ON CLUSTER, no privilege"
same_error "$user_none" "DROP TABLE $db.t ON CLUSTER @"
same_error "$user_create" "CREATE TABLE $db.t2 ON CLUSTER @ (x UInt8) ENGINE = Memory"
same_error "$user_none" "CREATE DATABASE ${db}2 ON CLUSTER @ ENGINE = Atomic"
same_error "$user_none" "ALTER TABLE $db.t ON CLUSTER @ ADD COLUMN y UInt8"
same_error "$user_none" "RENAME TABLE $db.t TO $db.t2 ON CLUSTER @"
same_error "$user_none" "SYSTEM FLUSH LOGS ON CLUSTER @"
same_error "$user_none" "GRANT ON CLUSTER @ SELECT ON $db.* TO CURRENT_USER"
same_error "$user_none" "BACKUP TABLE $db.t ON CLUSTER @ TO Null"
same_error "$user_none" "RESTORE TABLE $db.t ON CLUSTER @ FROM Null"
# In the test config `shard` is a public macro and `default_path_test` is a private one.
same_error "$user_none" "DROP TABLE $db.t ON CLUSTER @" "$known" "'{shard}'"
same_error "$user_none" "DROP TABLE $db.t ON CLUSTER @" "$known" "'{default_path_test}'"
# The automatic cluster of a `Replicated` database has the name of the database.
same_error "$user_none" "DROP TABLE @.t ON CLUSTER @" "$rdb" "${rdb}_missing"

echo "--- all needed privileges, the cluster exists"
run "$user_all" "SELECT * FROM cluster('$known', system.one)"
run "$user_all" "SELECT * FROM clusterAllReplicas('$known', system.one)"
run "$user_all" "DROP TABLE IF EXISTS $db.t2 ON CLUSTER $known"
run "$user_drop" "DROP TABLE $rdb.t ON CLUSTER $rdb"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = '$rdb'"

echo "--- all needed privileges, the cluster does not exist"
error_code "$user_all" "SELECT * FROM cluster($missing, system.one)"
error_code "$user_all" "SELECT * FROM clusterAllReplicas($missing, system.one)"
error_code "$user_all" "DESCRIBE TABLE fileCluster($missing, 'f', 'CSV', 'x UInt8')"
error_code "$user_all" "SELECT * FROM urlCluster($missing, 'http://localhost/', 'CSV', 'x UInt8')"
error_code "$user_url" "SELECT * FROM urlCluster($missing, 'http://allowed/', 'CSV', 'x UInt8')"
error_code "$user_all" "DESCRIBE TABLE viewIfPermitted(SELECT 'a' AS c ELSE fileCluster($missing, 'f', 'CSV', 'c String'))"
error_code "$user_all" "SELECT * FROM traceView('$trace_id', 40, $missing)"
error_code "$user_all" "CREATE TABLE $db.t2 (dummy UInt8) AS cluster($missing, system.one)"
error_code "$user_all" "CREATE TABLE $db.t2 (dummy UInt8) ENGINE = Remote($missing, system.one)"
error_code "$user_all" "DROP TABLE $db.t ON CLUSTER $missing"
error_code "$user_all" "BACKUP TABLE $db.t ON CLUSTER $missing TO Null"

$CLICKHOUSE_CLIENT -q "
DROP USER $users;
DROP DATABASE $db;
DROP DATABASE $rdb;
"
