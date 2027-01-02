#!/usr/bin/env bash
# `engine_file_skip_failed_data_files` skips a file if it is impossible to tell whether it exists, which fails before the
# file is opened. A loop of symlinks is such an error for any user, while root can search a directory without permissions.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR=${CLICKHOUSE_USER_FILES_UNIQUE:?}

cleanup() {
    rm -rf "$DATA_DIR"
}
trap cleanup EXIT

mkdir -p "$DATA_DIR"

echo 1 > "$DATA_DIR/good1.csv"
echo 3 > "$DATA_DIR/good2.csv"
ln -s "$DATA_DIR/loop" "$DATA_DIR/loop"

# The text of the error depends on the C library.
function run()
{
    echo "$1"
    $CLICKHOUSE_CLIENT -q "SELECT sum(a) FROM $2 SETTINGS engine_file_skip_failed_data_files = 0, max_threads = 1" 2>&1 \
        | grep -qE 'Too many levels of symbolic links|Symbolic link loop' && echo 'fails'
    # Every skipped file is logged with a warning, so silence server logs.
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "
        SELECT sum(a) FROM $2 SETTINGS engine_file_skip_failed_data_files = 1, max_threads = 1" 2>&1
}

run 'list' "file(['$DATA_DIR/good1.csv', '$DATA_DIR/loop/input.csv', '$DATA_DIR/good2.csv'], CSV, 'a UInt32')"
run 'single' "file('$DATA_DIR/loop/input.csv', CSV, 'a UInt32')"
run 'archive' "file('$DATA_DIR/loop/input.zip :: input.csv', CSV, 'a UInt32')"
run 'archive with globs' "file('$DATA_DIR/loop/input.zip :: *.csv', CSV, 'a UInt32')"
run 'cluster' "fileCluster('test_shard_localhost', '$DATA_DIR/loop/input.csv', CSV, 'a UInt32')"

# An alternative that does not resolve is not a match of a pattern, whatever the setting.
echo 'alternatives'
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "
    SELECT sum(a) FROM file('$DATA_DIR/{good1,loop/input,good2}.csv', CSV, 'a UInt32')
    SETTINGS engine_file_skip_failed_data_files = 1, max_threads = 1" 2>&1

# A path outside of the directory of user files is still rejected.
echo 'outside'
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "
    SELECT sum(a) FROM file('/dev/null/input.csv', CSV, 'a UInt32')
    SETTINGS engine_file_skip_failed_data_files = 1" 2>&1 | grep -o -m1 'DATABASE_ACCESS_DENIED'
