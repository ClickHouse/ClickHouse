#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# no-fasttest: SFTP requires libssh, which is not in the fast test build.
# no-replicated-database: that mode installs a replicated access storage, which widens the grants on SFTP
# (https://github.com/ClickHouse/ClickHouse/issues/111402).

# A table with the `SFTP` engine, or created from the `sftp` table function, whose first argument is a named
# collection, is created with `ON CLUSTER` by a user who may use the collection: the hosts of the distributed DDL
# replay the query with the rights on the named collections that the query names.
# The structure is given, so nothing is sent to the server of the URL, where nothing listens.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}_atomic"
nc="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "DROP DATABASE IF EXISTS $db SYNC; DROP NAMED COLLECTION IF EXISTS $nc; DROP USER IF EXISTS $user;"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m -q "
    CREATE DATABASE $db ENGINE = Atomic;
    CREATE NAMED COLLECTION $nc AS url = 'sftp://reader@127.0.0.1:1/file.csv', format = 'CSV';
    CREATE USER $user;
    GRANT CREATE TABLE ON $db.* TO $user;
    GRANT READ, WRITE ON SFTP TO $user;
    GRANT CLUSTER ON *.* TO $user;
    GRANT NAMED COLLECTION ON $nc TO $user;"

for definition in "ENGINE = SFTP($nc)" "AS sftp($nc)"; do
    for on_cluster in "" "ON CLUSTER test_shard_localhost"; do
        ${CLICKHOUSE_CLIENT} --user "$user" -q "CREATE TABLE $db.t $on_cluster (x UInt8) $definition FORMAT Null" 2>&1 \
            | grep -o -m1 "Code: [0-9]*\|the grant [^:.()]*" | sed "s/$nc/nc/"
        echo "${definition/$nc/nc}${on_cluster:+, $on_cluster}: $(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name = 't'")"
        ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS $db.t SYNC"
    done
done
