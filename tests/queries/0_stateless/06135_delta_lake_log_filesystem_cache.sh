#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: delta-kernel-rs is not in fast test, depends on S3
# Tag no-msan: delta-kernel-rs is not built with MSan

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE}"
PREFIX="${CLICKHOUSE_TEST_UNIQUE_NAME}"
S3="http://localhost:11111/test/${PREFIX}"

rm -rf "$DIR"
mkdir -p "$DIR"

$CLICKHOUSE_CLIENT -m -q "
SET allow_delta_lake_writes = 1, allow_delta_lake_create_table = 1;
CREATE TABLE t_write (id Int32, s String) ENGINE = DeltaLakeLocal('$DIR/t', Parquet);
INSERT INTO t_write VALUES (1, 'a');
INSERT INTO t_write VALUES (2, 'b'), (3, 'c');
INSERT INTO t_write VALUES (4, 'd');
DROP TABLE t_write;
"

# Data files first, then the log in version order, so a copy that stops at a failed statement leaves no commit that references a missing file.
function table_files()
{
    (
        cd "$1" || exit 1
        find . -type f -not -path './_delta_log/*' -printf '%P\n'
        find _delta_log -type f -name '*.json' | LC_ALL=C sort
        find _delta_log -type f -not -name '*.json' | LC_ALL=C sort
    )
}

table_files "$DIR/t" | while read -r file; do
    echo "INSERT INTO FUNCTION s3('$S3/t/$file', 'test', 'testtest', 'RawBLOB') SELECT * FROM file('$DIR/t/$file', 'RawBLOB');"
done | $CLICKHOUSE_CLIENT -m

SETTINGS="filesystem_cache_name = 'cache_for_readbigat', enable_filesystem_cache = 1,
    read_from_filesystem_cache_if_exists_otherwise_bypass_cache = 0, table_engine_read_through_distributed_cache = 0"

for run in cold warm; do
    $CLICKHOUSE_CLIENT -q "
    SELECT count() FROM deltaLake('$S3/t/', 'test', 'testtest', SETTINGS delta_lake_read_through_object_storage = 1)
    SETTINGS $SETTINGS, log_comment = '${PREFIX}_$run'"
done

$CLICKHOUSE_CLIENT -m -q "
SYSTEM FLUSH LOGS query_log;
SELECT
    replaceOne(log_comment, '${PREFIX}_', ''),
    if(log_comment LIKE '%_cold',
        ProfileEvents['CachedReadBufferReadFromSourceBytes'] > 0,
        ProfileEvents['CachedReadBufferReadFromSourceBytes'] = 0 AND ProfileEvents['CachedReadBufferReadFromCacheBytes'] > 0)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '${PREFIX}_%'
ORDER BY event_time_microseconds;
"

rm -rf "$DIR"
