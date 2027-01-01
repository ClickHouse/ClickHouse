#!/usr/bin/env bash
# Tags: no-parallel
# Tag no-parallel: `RESTORE` can only restore all roles or none, so a `RESTORE` of a parallel test could recreate our role before we expect that

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The hosts of `RESTORE ... ON CLUSTER` may read only some named collections, but may grant the rights on all of them: a
# role restored with `restore_access_entities_with_current_grants` keeps its grants on named collections.

nc="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}"
role="role_${CLICKHOUSE_TEST_UNIQUE_NAME}"
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "DROP ROLE IF EXISTS $role; DROP NAMED COLLECTION IF EXISTS $nc;"
}
trap cleanup EXIT
cleanup

grants()
{
    ${CLICKHOUSE_CLIENT} -q "SHOW GRANTS FOR $role" | sed "s/$nc/nc/; s/$role/role/"
}

${CLICKHOUSE_CLIENT} -m -q "
    CREATE NAMED COLLECTION $nc AS key = 'value';
    CREATE ROLE $role;
    GRANT NAMED COLLECTION ON $nc TO $role;
    BACKUP TABLE system.roles TO $backup FORMAT Null;
    DROP ROLE $role;
    RESTORE TABLE system.roles ON CLUSTER test_shard_localhost FROM $backup
        SETTINGS restore_access_entities_with_current_grants = 1 FORMAT Null;"
grants
