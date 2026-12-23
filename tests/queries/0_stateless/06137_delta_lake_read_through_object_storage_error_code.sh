#!/usr/bin/env bash
# Tags: no-fasttest, no-msan, no-parallel
# Tag no-fasttest: delta-kernel-rs is not in fast test, depends on S3
# Tag no-msan: delta-kernel-rs is not built with MSan
# Tag no-parallel: toggles a global failpoint

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE}"
S3="http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}"

on_exit() {
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT s3_read_inject_etag_mismatch" 2>/dev/null
    rm -rf "$DIR"
}
trap on_exit EXIT

rm -rf "$DIR"
mkdir -p "$DIR"

$CLICKHOUSE_CLIENT -m -q "
SET allow_delta_lake_writes = 1, allow_delta_lake_create_table = 1;
CREATE TABLE t_write (id Int32) ENGINE = DeltaLakeLocal('$DIR/t', Parquet);
INSERT INTO t_write VALUES (1), (2);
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

function query()
{
    echo "SELECT count() FROM deltaLake('$S3/t/', 'test', 'testtest', SETTINGS delta_lake_read_through_object_storage = 1) SETTINGS parallel_replicas_for_cluster_engines = 0, s3_validate_etag_on_read = $1"
}

$CLICKHOUSE_CLIENT -q "$(query 1)"

$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT s3_read_inject_etag_mismatch"

code=$($CLICKHOUSE_CLIENT -q "$(query 1)" 2>&1 | grep -o -m1 'Code: [0-9]*' | grep -o '[0-9]*')
$CLICKHOUSE_CLIENT -q "SELECT errorCodeToName(${code:-0})"

$CLICKHOUSE_CLIENT -q "$(query 0)"
