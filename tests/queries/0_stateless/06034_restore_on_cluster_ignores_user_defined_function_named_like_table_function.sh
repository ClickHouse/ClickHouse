#!/usr/bin/env bash
# Tags: no-parallel
# Tag no-parallel: creates a user-defined function with the global name `fuzzJSON`

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A restored definition is checked as its text says, whatever user-defined functions the initiator has: a host may not
# have a function `fuzzJSON` and read the collection. So the initiator of `RESTORE ... ON CLUSTER` requires the grant on
# a collection in a table function argument also when it has a user-defined function of the same name.

db="${CLICKHOUSE_DATABASE}_atomic"
nc="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "
        DROP DATABASE IF EXISTS $db SYNC; DROP FUNCTION IF EXISTS fuzzJSON;
        DROP NAMED COLLECTION IF EXISTS $nc; DROP USER IF EXISTS $user;"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m -q "
    CREATE DATABASE $db ENGINE = Atomic;
    CREATE NAMED COLLECTION $nc AS json_str = '{}';
    CREATE TABLE $db.t (json String) ENGINE = Remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', fuzzJSON($nc));
    BACKUP TABLE $db.t TO $backup SETTINGS structure_only = 1 FORMAT Null;
    CREATE FUNCTION fuzzJSON AS x -> x;
    CREATE USER $user;
    GRANT CREATE TABLE ON $db.* TO $user;
    GRANT CLUSTER, REMOTE ON *.* TO $user;
    GRANT TABLE ENGINE ON Remote TO $user;
    GRANT READ ON DISK TO $user;"

# Prints whether the initiator or a host refused, and the missing grant.
output=$(${CLICKHOUSE_CLIENT} --user "$user" -q "
    RESTORE TABLE $db.t AS $db.restored ON CLUSTER test_shard_localhost FROM $backup SETTINGS structure_only = 1 FORMAT Null" 2>&1)
where=$(grep -q "There was an error on" <<< "$output" && echo host || echo initiator)
echo "$where: $(grep -o -m1 "the grant [^:.()]*" <<< "$output" | head -1 | sed "s/$nc/nc/")"
