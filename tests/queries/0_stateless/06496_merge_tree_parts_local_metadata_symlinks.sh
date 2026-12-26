#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database, no-shared-merge-tree
# no-shared-merge-tree: custom disk

# An object storage disk with `local` metadata keeps a file for every file of a part in its metadata directory and
# reads them through a local disk, which follows symlinks. A metadata file of a part of `mergeTreeParts` must not
# lead outside of the metadata directory, even if the directory of the part is inside of it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ROOT="${CLICKHOUSE_DISKS_FILES}/mtp_metadata_symlinks_${CLICKHOUSE_DATABASE}"
DISK="type = object_storage, object_storage_type = local, metadata_type = local, path = '${ROOT}/data/', metadata_path = '${ROOT}/metadata/'"
INDEX_GRANULARITY_BYTES=10485760
TOKEN="token_outside_of_the_metadata_directory"

rm -rf "${ROOT}"

# A part on such a disk is written by `clickhouse-local` into a directory of the test itself, so that the test does
# not touch any part of the server.
PART_PATH=$(${CLICKHOUSE_LOCAL} --path "${ROOT}/source" --query "
    CREATE TABLE mtp_local_metadata_source (id UInt64)
    ENGINE = MergeTree ORDER BY id
    SETTINGS disk = disk(${DISK}),
        index_granularity = 512,
        index_granularity_bytes = ${INDEX_GRANULARITY_BYTES},
        min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
    INSERT INTO mtp_local_metadata_source SELECT number FROM numbers(10);
    SELECT path FROM system.parts WHERE database = currentDatabase() AND table = 'mtp_local_metadata_source' AND active" \
    -- --custom_local_disks_base_directory="${ROOT}/")

# Prints what is read from the part at the path $1 of the disk: the count and the sum of the rows, the name of the
# error, or the content of the file outside of the metadata directory if the error shows it.
function read_part()
{
    ${CLICKHOUSE_CLIENT} --query "
        SELECT count(), sum(id) FROM mergeTreeParts(
            structure('id UInt64'),
            parts(Wide(path = '$1', marks_count = 2, ranges = [(0, 1)], has_lightweight_delete = 0)),
            disk(${DISK}),
            table_settings(index_granularity_bytes = ${INDEX_GRANULARITY_BYTES}))" 2>&1 \
        | grep -o -m 1 -E "^[0-9]+\s+[0-9]+$|${TOKEN}|BAD_ARGUMENTS" | head -n 1
}

echo "-- a part with its metadata files in the metadata directory"
read_part "${PART_PATH#"${ROOT}/metadata/"}"

# The file with the marks is there for the type of the part to be found, so that `columns.txt` is the first file read.
mkdir -p "${ROOT}/outside/all_1_1_0"
echo "${TOKEN}" > "${ROOT}/outside/all_1_1_0/columns.txt"
touch "${ROOT}/outside/all_1_1_0/id.mrk2"

echo "-- a metadata file that is a symlink to a file outside of the metadata directory"
mkdir -p "${ROOT}/metadata/file_link/all_1_1_0"
ln -s "${ROOT}/outside/all_1_1_0/columns.txt" "${ROOT}/metadata/file_link/all_1_1_0/columns.txt"
touch "${ROOT}/metadata/file_link/all_1_1_0/id.mrk2"
read_part 'file_link/all_1_1_0/'

echo "-- a part directory that is a symlink to a directory outside of the metadata directory"
mkdir -p "${ROOT}/metadata/directory_link"
ln -s "${ROOT}/outside/all_1_1_0" "${ROOT}/metadata/directory_link/all_1_1_0"
read_part 'directory_link/all_1_1_0/'

rm -rf "${ROOT}"
