#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database, no-shared-merge-tree, no-random-merge-tree-settings
# no-shared-merge-tree: custom disk
# no-random-merge-tree-settings: the table function is given the granularity of the source tables explicitly

# A filtered `READ ON URL` grant is matched against the `endpoint` of a `web` disk, and the disk reads below it.
# An HTTP server decodes the percent-encoding of a path before it resolves `..`, so a part path with `%2e%2e/`
# would read what is outside of the endpoint.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DISK_ROOT="${CLICKHOUSE_DISKS_FILES}/mtp_web_${CLICKHOUSE_DATABASE}"
WEB_ROOT="${DISK_ROOT}/http"
USER="user_mtpw_${CLICKHOUSE_DATABASE}"
INDEX_GRANULARITY_BYTES=10485760

${CLICKHOUSE_CLIENT} --query "
    DROP TABLE IF EXISTS mtp_allowed SYNC;
    DROP TABLE IF EXISTS mtp_private SYNC;
    CREATE TABLE mtp_allowed (id UInt64) ENGINE = MergeTree ORDER BY id
    SETTINGS disk = disk(type = local, path = '${DISK_ROOT}/allowed/'),
        index_granularity = 512,
        index_granularity_bytes = ${INDEX_GRANULARITY_BYTES},
        min_bytes_for_wide_part = 0,
        min_rows_for_wide_part = 0;
    CREATE TABLE mtp_private (id UInt64) ENGINE = MergeTree ORDER BY id
    SETTINGS disk = disk(type = local, path = '${DISK_ROOT}/private/'),
        index_granularity = 512,
        index_granularity_bytes = ${INDEX_GRANULARITY_BYTES},
        min_bytes_for_wide_part = 0,
        min_rows_for_wide_part = 0;
    INSERT INTO mtp_allowed SELECT number FROM numbers(10);
    INSERT INTO mtp_private SELECT 1000 + number FROM numbers(20);"

# The files as a static web server has them: one part in `allowed/` and one in `private/`, and an `.index` file with
# the names and the sizes of the files in every directory.
rm -rf "${WEB_ROOT}"
for name in allowed private
do
    PART_PATH=$(${CLICKHOUSE_CLIENT} --query "SELECT path FROM system.parts WHERE database = currentDatabase() AND table = 'mtp_${name}' AND active")
    mkdir -p "${WEB_ROOT}/${name}"
    cp -r "${PART_PATH}" "${WEB_ROOT}/${name}/all_1_1_0"
done

python3 -c "
import os, sys
for directory, subdirectories, files in os.walk(sys.argv[1]):
    with open(os.path.join(directory, '.index'), 'w') as index:
        for name in sorted(subdirectories):
            index.write(name + '\t1\n')
        for name in sorted(files):
            index.write(name + '\t0\t' + str(os.path.getsize(os.path.join(directory, name))) + '\n')
" "${WEB_ROOT}"

HTTP_PORT=$(python3 -c "
import socket
s = socket.socket()
s.bind(('127.0.0.1', 0))
print(s.getsockname()[1])
s.close()")

python3 -m http.server "${HTTP_PORT}" --bind 127.0.0.1 --directory "${WEB_ROOT}" > /dev/null 2>&1 &
HTTP_PID=$!
trap 'kill ${HTTP_PID} 2>/dev/null; wait ${HTTP_PID} 2>/dev/null' EXIT

for _ in $(seq 1 100)
do
    ${CLICKHOUSE_CURL} -o /dev/null "http://127.0.0.1:${HTTP_PORT}/.index" && break
    sleep 0.1
done

${CLICKHOUSE_CLIENT} --query "
    DROP USER IF EXISTS ${USER};
    CREATE USER ${USER};
    GRANT CREATE TEMPORARY TABLE ON *.* TO ${USER};
    GRANT READ ON URL('http://127.0.0.1:${HTTP_PORT}/allowed/.*') TO ${USER};"

# Prints what the user reads from the part at the path $2 of the disk with the directory $1 as its endpoint:
# the count and the sum of the rows, or the name of the error.
function read_part()
{
    ${CLICKHOUSE_CLIENT} --user "${USER}" --query "
        SELECT count(), sum(id) FROM mergeTreeParts(
            structure('id UInt64'),
            parts(Wide(path = '$2', marks_count = 2, ranges = [(0, 1)], has_lightweight_delete = 0)),
            disk(type = web, endpoint = 'http://127.0.0.1:${HTTP_PORT}/$1/'),
            table_settings(index_granularity_bytes = ${INDEX_GRANULARITY_BYTES}))" 2>&1 \
        | grep -o -m 1 -E '^[0-9]+\s+[0-9]+$|ACCESS_DENIED|BAD_ARGUMENTS' | head -n 1
}

echo "-- a part below the granted endpoint"
read_part allowed 'all_1_1_0/'

echo "-- an endpoint that is not granted"
read_part private 'all_1_1_0/'

echo "-- a path that leaves the granted endpoint once the server decodes it"
read_part allowed '%2e%2e/private/all_1_1_0/'
read_part allowed '%2E%2E/private/all_1_1_0/'
read_part allowed '..%2fprivate/all_1_1_0/'
read_part allowed '%2e%2e%2Fprivate%2Fall_1_1_0/'
read_part allowed 'all_1_1_0/%2e%2e/%2e%2e/private/all_1_1_0/'
read_part allowed '%252e%252e/private/all_1_1_0/'
read_part allowed '..%5cprivate%5call_1_1_0/'

${CLICKHOUSE_CLIENT} --query "
    DROP USER ${USER};
    DROP TABLE mtp_allowed SYNC;
    DROP TABLE mtp_private SYNC;"
rm -rf "${WEB_ROOT}"
