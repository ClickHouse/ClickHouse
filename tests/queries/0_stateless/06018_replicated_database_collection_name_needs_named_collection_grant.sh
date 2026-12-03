#!/usr/bin/env bash
# Tags: zookeeper

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The setting `collection_name` of a `Replicated` database reads the credentials of the cluster from a named collection,
# so it requires the grant `NAMED COLLECTION` on that collection.

db="${CLICKHOUSE_DATABASE}_replicated"
nc="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "DROP DATABASE IF EXISTS $db SYNC; DROP NAMED COLLECTION IF EXISTS $nc; DROP USER IF EXISTS $user;"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m -q "
    CREATE NAMED COLLECTION $nc AS cluster_username = 'default', cluster_password = '';
    CREATE USER $user;
    GRANT CREATE DATABASE ON $db.* TO $user;
    GRANT TABLE ENGINE ON * TO $user;"

create_database()
{
    ${CLICKHOUSE_CLIENT} --user "$user" -q "
        CREATE DATABASE $db ENGINE = Replicated('/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/$db', 's1', 'r1')
        SETTINGS collection_name = '$nc'" 2>&1 | grep -o -m1 "the grant [^:.()]*" | sed "s/$nc/nc/"
    ${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.databases WHERE name = '$db'"
}

echo "without NAMED COLLECTION"
create_database

echo "with NAMED COLLECTION"
${CLICKHOUSE_CLIENT} -q "GRANT NAMED COLLECTION ON $nc TO $user"
create_database
