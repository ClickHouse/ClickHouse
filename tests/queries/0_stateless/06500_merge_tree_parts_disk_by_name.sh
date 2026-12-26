#!/usr/bin/env bash
# Tags: no-fasttest, no-object-storage, no-replicated-database, no-shared-merge-tree, no-random-merge-tree-settings
# no-fasttest: S3 disks
# no-shared-merge-tree: a table on a disk that is given by its name
# no-random-merge-tree-settings: the table function is given the granularity of the source table explicitly

# `disk('name')` of `mergeTreeParts` names a disk of the server instead of describing one, so that no disk is created
# for the query. The disk has to be in the server setting `allowed_disks_for_table_engines`, and the query needs the
# `READ` grant on the source of the disk without a filter.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

USER="user_mtpn_${CLICKHOUSE_DATABASE}"
INDEX_GRANULARITY_BYTES=10485760
STRUCTURE="id UInt64, s String"

# Prints the description of the active parts of the table `mtp_by_name`, with the paths relative to the root of the disk $1.
function parts_of_table()
{
    ${CLICKHOUSE_CLIENT} --format TSVRaw --query "
        WITH (SELECT path FROM system.disks WHERE name = '$1') AS disk_root
        SELECT arrayStringConcat(groupArray(
            part_type || '(path = ''' || if(startsWith(path, disk_root), substring(path, length(disk_root) + 1), path)
            || ''', marks_count = ' || toString(marks)
            || ', ranges = [(0, ' || toString(marks - 1) || ')], has_lightweight_delete = 0)'), ', ')
        FROM system.parts WHERE database = currentDatabase() AND table = 'mtp_by_name' AND active"
}

# A disk with the metadata in the object storage, and a cache over a disk with the metadata on the server.
for disk in s3_plain_rewritable s3_cache
do
    echo "-- ${disk}"
    ${CLICKHOUSE_CLIENT} --query "
        DROP TABLE IF EXISTS mtp_by_name SYNC;
        CREATE TABLE mtp_by_name (${STRUCTURE}) ENGINE = MergeTree ORDER BY id
        SETTINGS disk = '${disk}',
            index_granularity = 100,
            index_granularity_bytes = ${INDEX_GRANULARITY_BYTES},
            min_bytes_for_wide_part = 0,
            min_rows_for_wide_part = 0;
        INSERT INTO mtp_by_name SELECT number, toString(number) FROM numbers(1000);"

    PARTS=$(parts_of_table "${disk}")
    FUNCTION="mergeTreeParts(structure('${STRUCTURE}'), parts(${PARTS}), disk('${disk}'), table_settings(index_granularity_bytes = ${INDEX_GRANULARITY_BYTES}))"

    ${CLICKHOUSE_CLIENT} --query "
        SELECT count(), sum(id), sum(length(s)) FROM mtp_by_name;
        SELECT count(), sum(id), sum(length(s)) FROM ${FUNCTION};
        SELECT count(), sum(id) FROM ${FUNCTION} WHERE id >= 950;"
    ${CLICKHOUSE_CLIENT} --query "DESCRIBE ${FUNCTION}" | cut -f 1,2
done

# The table is on `s3_cache` now.
echo "-- the grant"
${CLICKHOUSE_CLIENT} --query "
    DROP USER IF EXISTS ${USER};
    CREATE USER ${USER};
    GRANT CREATE TEMPORARY TABLE ON *.* TO ${USER};"

function read_as_user()
{
    ${CLICKHOUSE_CLIENT} --user "${USER}" --query "SELECT count(), sum(id) FROM ${FUNCTION}" 2>&1 \
        | grep -o -m 1 -E '^[0-9]+\s+[0-9]+$|ACCESS_DENIED|BAD_ARGUMENTS' | head -n 1
}

read_as_user
${CLICKHOUSE_CLIENT} --query "GRANT READ ON S3('http://localhost:11111/test/.*') TO ${USER}"
read_as_user
${CLICKHOUSE_CLIENT} --query "GRANT READ ON S3 TO ${USER}"
read_as_user

echo "-- a disk that is not in the list, one that does not exist, and other forms of the argument"
function parse_with_disk()
{
    ${CLICKHOUSE_CLIENT} --query "
        SELECT count() FROM mergeTreeParts(structure('${STRUCTURE}'), parts(), disk($1), table_settings(index_granularity_bytes = ${INDEX_GRANULARITY_BYTES}))" 2>&1 \
        | grep -o -m 1 -E '^[0-9]+$|ACCESS_DENIED|BAD_ARGUMENTS|UNKNOWN_DISK' | head -n 1
}

parse_with_disk "'default'"
parse_with_disk "'no_such_disk_${CLICKHOUSE_DATABASE}'"
parse_with_disk "'s3_cache', 's3_cache'"
parse_with_disk "name = 's3_cache'"
parse_with_disk "'s3_cache'"

${CLICKHOUSE_CLIENT} --query "
    DROP USER ${USER};
    DROP TABLE mtp_by_name SYNC;"
