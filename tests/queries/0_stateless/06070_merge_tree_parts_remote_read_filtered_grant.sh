#!/usr/bin/env bash
# Tags: no-fasttest, no-object-storage, no-replicated-database, no-shared-merge-tree, no-random-merge-tree-settings
# no-fasttest: an S3 disk
# no-shared-merge-tree: custom disk
# no-random-merge-tree-settings: the table function is given the granularity of the source table explicitly

# A `mergeTreeParts` query that reads marks from an S3 disk needs only the `READ` grant on `S3`, filtered by the
# location of the disk, as an empty read does. The disk it creates is read-only and lives only for the query, so it
# must not require the unfiltered `READ` and `WRITE` grants that a custom disk of a table needs.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

USER="user_mtp_remote_${CLICKHOUSE_DATABASE}"
S3_ROOT="http://localhost:11111/test/mtp_remote_grant_${CLICKHOUSE_DATABASE}/"
S3_CREDENTIALS="access_key_id = 'test', secret_access_key = 'testtest'"
INDEX_GRANULARITY_BYTES=10485760

# A backup stores the files of a part as they are, so the part can be read from S3 by a disk with `plain` metadata.
${CLICKHOUSE_CLIENT} --query "
    DROP TABLE IF EXISTS mtp_source;
    CREATE TABLE mtp_source (id UInt64) ENGINE = MergeTree ORDER BY id
    SETTINGS index_granularity = 256, index_granularity_bytes = ${INDEX_GRANULARITY_BYTES}, min_bytes_for_wide_part = 0;
    INSERT INTO mtp_source SELECT number FROM numbers(1000);"

MARKS=$(${CLICKHOUSE_CLIENT} --query "
    SELECT marks FROM system.parts WHERE database = currentDatabase() AND table = 'mtp_source' AND active")

${CLICKHOUSE_CLIENT} --query "
    BACKUP TABLE mtp_source TO S3('${S3_ROOT}allowed/backup', 'test', 'testtest') FORMAT Null"

PART_PATH="backup/data/${CLICKHOUSE_DATABASE}/mtp_source/all_1_1_0/"

function read_part()
{
    ${CLICKHOUSE_CLIENT} --user "${USER}" --query "
        SELECT count(), sum(id) FROM mergeTreeParts(
            structure('id UInt64'),
            parts(Wide(path = '${PART_PATH}', marks_count = ${MARKS}, ranges = [(0, $((MARKS - 1)))], has_lightweight_delete = 0)),
            disk(type = s3, metadata_type = plain, endpoint = '$1', ${S3_CREDENTIALS}),
            table_settings(index_granularity_bytes = ${INDEX_GRANULARITY_BYTES}))" 2>&1 | grep -o "ACCESS_DENIED\|^[0-9]\+.[0-9]\+$" | head -1
}

${CLICKHOUSE_CLIENT} --query "
    DROP USER IF EXISTS ${USER};
    CREATE USER ${USER};
    GRANT CREATE TEMPORARY TABLE ON *.* TO ${USER};
    GRANT READ ON S3('${S3_ROOT}allowed/.*') TO ${USER};"

echo "-- READ ON S3 filtered to the location of the disk"
read_part "${S3_ROOT}allowed/"
echo "-- a location the grant does not cover"
read_part "${S3_ROOT}other/"

${CLICKHOUSE_CLIENT} --query "
    DROP USER ${USER};
    DROP TABLE mtp_source;"
