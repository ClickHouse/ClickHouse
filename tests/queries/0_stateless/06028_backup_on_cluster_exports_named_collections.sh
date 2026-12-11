#!/usr/bin/env bash
# Tags: no-parallel
# Tag no-parallel: `BACKUP TABLE system.named_collections` takes every named collection of the server, and `RESTORE` re-creates them

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The hosts of `BACKUP ... ON CLUSTER` run without the user. They export the named collections that the user may read
# with all their values: the initiator requires the rights to read them. With `backup_named_collections = 0` nothing is
# exported, so no rights are required.

nc="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "DROP NAMED COLLECTION IF EXISTS $nc; DROP USER IF EXISTS $user;"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m -q "
    CREATE NAMED COLLECTION $nc AS key = 'value';
    BACKUP TABLE system.named_collections ON CLUSTER test_shard_localhost TO $backup FORMAT Null;
    DROP NAMED COLLECTION $nc;
    RESTORE TABLE system.named_collections FROM $backup FORMAT Null;"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.named_collections WHERE name = '$nc'"

${CLICKHOUSE_CLIENT} -m -q "
    CREATE USER $user;
    GRANT BACKUP, CLUSTER ON *.* TO $user;
    GRANT WRITE ON DISK TO $user;"
${CLICKHOUSE_CLIENT} --user "$user" -q "
    BACKUP TABLE system.named_collections ON CLUSTER test_shard_localhost TO Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_without_collections')
    SETTINGS backup_named_collections = 0 FORMAT Null" 2>&1 | grep -o -m1 "the grant [^:.()]*"
echo "backup without the collections: done"
