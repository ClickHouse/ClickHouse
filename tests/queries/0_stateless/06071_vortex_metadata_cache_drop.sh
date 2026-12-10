#!/usr/bin/env bash
# Tags: no-fasttest, no-msan, no-parallel
# ^ the Vortex format is not included in the fast test and MSan builds; the test clears the cache of the whole server

# `SYSTEM DROP VORTEX METADATA CACHE` needs its privilege. A user without the privilege gets an error and the footer
# stays in the cache. With the privilege the cache is cleared, and the next read of the file is a miss.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE="${CLICKHOUSE_DATABASE}_06071.vortex"
DATA_FILE="${USER_FILES_PATH:?}/${FILE}"
user="user_06071_${CLICKHOUSE_DATABASE}"
trap 'rm -f "$DATA_FILE"; ${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS $user"' EXIT

${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS $user"
${CLICKHOUSE_CLIENT} --query "CREATE USER $user IDENTIFIED WITH no_password"

# The hashes do not compress, so the file is well over the 64 KiB that Vortex reads to find its footer.
${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION file('${FILE}') SELECT number AS x, cityHash64(number) AS h FROM numbers(20000) SETTINGS engine_file_truncate_on_insert = 1"
# The modification time is far in the past, so the version of the file identifies its content.
touch -m -d '2020-01-01 00:00:01' "$DATA_FILE"

query() {
    ${CLICKHOUSE_CLIENT} --log_comment "06071-$1" --query "SELECT '$1', count(), sum(x) FROM file('${FILE}')"
}

query first
query cached
${CLICKHOUSE_CLIENT} --user "$user" --query "SYSTEM DROP VORTEX METADATA CACHE" 2>&1 | grep -o -m 1 'ACCESS_DENIED'
query after-denied
${CLICKHOUSE_CLIENT} --query "SYSTEM DROP VORTEX METADATA CACHE"
query after-drop

${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} --query "
    SELECT replaceOne(log_comment, '06071-', ''), ProfileEvents['VortexMetadataCacheHits'], ProfileEvents['VortexMetadataCacheMisses']
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06071-%'
    ORDER BY event_time_microseconds"
