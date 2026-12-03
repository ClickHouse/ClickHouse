#!/usr/bin/env bash
# Tags: no-parallel
# Tag no-parallel: `BACKUP TABLE system.named_collections` takes every named collection of the server, and `RESTORE` re-creates them

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The hosts of `BACKUP ... ON CLUSTER` run without the user. They export the named collections that the user may read
# with all their values: the initiator requires the rights to read them.

nc="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}"
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP NAMED COLLECTION IF EXISTS $nc"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m -q "
    CREATE NAMED COLLECTION $nc AS key = 'value';
    BACKUP TABLE system.named_collections ON CLUSTER test_shard_localhost TO $backup FORMAT Null;
    DROP NAMED COLLECTION $nc;
    RESTORE TABLE system.named_collections FROM $backup FORMAT Null;"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.named_collections WHERE name = '$nc'"
