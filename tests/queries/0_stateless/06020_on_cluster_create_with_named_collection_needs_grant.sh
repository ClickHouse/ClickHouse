#!/usr/bin/env bash
# Tags: zookeeper

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table with an engine that takes a named collection as its first argument requires the grant `NAMED COLLECTION` on it,
# also when other hosts create it: with `ON CLUSTER`, in a `Replicated` database, and when the engine comes from `AS table`.

db="${CLICKHOUSE_DATABASE}_atomic"
db_replicated="${CLICKHOUSE_DATABASE}_replicated"
nc="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "
        DROP DATABASE IF EXISTS $db SYNC; DROP DATABASE IF EXISTS $db_replicated SYNC;
        DROP NAMED COLLECTION IF EXISTS $nc; DROP USER IF EXISTS $user;"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m -q "
    CREATE DATABASE $db ENGINE = Atomic;
    CREATE DATABASE $db_replicated ENGINE = Replicated('/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/$db_replicated', 's1', 'r1');
    CREATE NAMED COLLECTION $nc AS url = 'http://localhost:11111/${CLICKHOUSE_TEST_UNIQUE_NAME}.tsv', format = 'TSV';
    CREATE TABLE $db.source (x UInt32) ENGINE = URL($nc);
    CREATE USER $user;
    GRANT CREATE TABLE ON $db.* TO $user;
    GRANT CREATE TABLE ON $db_replicated.* TO $user;
    GRANT SELECT ON $db.source TO $user;
    GRANT TABLE ENGINE ON URL TO $user;
    GRANT READ, WRITE ON URL TO $user;
    GRANT CLUSTER ON *.* TO $user;"

# Prints the missing grant or whether the table was created.
create_table()
{
    local label=$1 database=$2 query=$3
    local output
    output=$(${CLICKHOUSE_CLIENT} --user "$user" -q "$query FORMAT Null" 2>&1 | grep -o -m1 "the grant [^:.()]*" | sed "s/$nc/nc/")
    echo "$label: ${output:-$(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$database' AND name = 't'")}"
    ${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode none -q "DROP TABLE IF EXISTS $database.t SYNC"
}

create_all()
{
    create_table local "$db" "CREATE TABLE $db.t (x UInt32) ENGINE = URL($nc)"
    create_table "on cluster" "$db" "CREATE TABLE $db.t ON CLUSTER test_shard_localhost (x UInt32) ENGINE = URL($nc)"
    create_table "replicated database" "$db_replicated" "CREATE TABLE $db_replicated.t (x UInt32) ENGINE = URL($nc)"
    create_table "replicated database, as table" "$db_replicated" "CREATE TABLE $db_replicated.t AS $db.source"
}

echo "without NAMED COLLECTION"
create_all

echo "with NAMED COLLECTION"
${CLICKHOUSE_CLIENT} -q "GRANT NAMED COLLECTION ON $nc TO $user"
create_all
