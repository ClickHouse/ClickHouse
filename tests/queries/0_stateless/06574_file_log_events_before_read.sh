#!/usr/bin/env bash

# A file that disappears from the directory and comes back before the table reads it is delivered to the view once.
# The same for a symlink whose target disappears and comes back: macOS reports it as removed and added again.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

logs_dir=${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}
# On the same filesystem, so that a file moved out and back keeps its inode.
outside_dir=${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}_outside

rm -rf "${logs_dir:?}" "${outside_dir:?}"
mkdir -p "${logs_dir}" "${outside_dir}"

printf '1\n2\n' > "${logs_dir}/a.csv"
printf '10\n' > "${outside_dir}/target.csv"
ln -s "${outside_dir}/target.csv" "${logs_dir}/link.csv"

# One stream: the files are read one after another.
${CLICKHOUSE_CLIENT} --query "
CREATE TABLE file_log (id Int64) ENGINE = FileLog('${logs_dir}/', 'CSV')
SETTINGS max_threads = 1, poll_directory_watch_events_backoff_init = 100, poll_directory_watch_events_backoff_max = 100"

# There is no view yet, so nothing is read and the directory events stay queued.
# The macOS watcher compares listings of the directory: it must list it once without the files.
mv "${logs_dir}/a.csv" "${outside_dir}/a.csv"
mv "${outside_dir}/target.csv" "${outside_dir}/target.moved"
sleep 1
mv "${outside_dir}/a.csv" "${logs_dir}/a.csv"
mv "${outside_dir}/target.moved" "${outside_dir}/target.csv"
# The events must be queued before the first read.
sleep 2

${CLICKHOUSE_CLIENT} --query "
CREATE TABLE dst (id Int64) ENGINE = MergeTree ORDER BY id;
CREATE MATERIALIZED VIEW mv TO dst AS SELECT id FROM file_log"

# Waits until the view got the row $1.
function wait_for_row()
{
    local start=$EPOCHSECONDS
    while [[ "$(${CLICKHOUSE_CLIENT} --query "SELECT count() > 0 FROM dst WHERE id = $1")" != "1" ]] && ((EPOCHSECONDS - start < 120)); do
        sleep 0.2
    done
}

wait_for_row 2
wait_for_row 10

# The events of a new file are applied after all earlier ones: a second read of the other files would have happened by then.
printf '3\n' > "${logs_dir}/b.csv"
wait_for_row 3

${CLICKHOUSE_CLIENT} --query "SELECT id, count() FROM dst GROUP BY id ORDER BY id"

${CLICKHOUSE_CLIENT} --query "
DROP TABLE mv;
DROP TABLE file_log;
DROP TABLE dst"
rm -rf "${logs_dir:?}" "${outside_dir:?}"
