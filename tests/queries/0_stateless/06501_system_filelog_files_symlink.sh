#!/usr/bin/env bash
# Tags: no-darwin
# Tag no-darwin: the macOS directory watcher follows symlinks, so it reports a symlink whose target went away as a
# removed file and the file has no row, while on Linux the file stays in the table and is retried.

# system.filelog_files shows a symlink in a directory whose target is gone as stuck with its own error, also when the
# round fails on another file, and as consuming once it can be read. A target recreated with a new inode gets the
# exception of the round that reads it.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

dir=${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}
target="${dir}_target.jsonl"
target_2="${dir}_target_2.jsonl"
mkdir -p "${dir}"
rm -rf "${dir:?}"/*

function wait_for_file_state()
{
    local start=$EPOCHSECONDS
    until [ "$(${CLICKHOUSE_CLIENT} -q "SELECT state FROM system.filelog_files
        WHERE database = currentDatabase() AND table = 'file_log' AND file_name = '$1'")" = "$2" ]; do
        if ((EPOCHSECONDS - start > 120)); then echo "Timeout waiting for $1 to be $2"; exit 1; fi
        sleep 0.1
    done
}

echo '-- a file that a failed round marked stuck and that could not be opened is consuming once it can be read'
# The first round fails on bad.jsonl while the symlink targets of link.jsonl and link_2.jsonl are gone, so all files are stuck.
printf '{"a":0}\n' > "${dir}/bad.jsonl"
printf '{"a":7}\n' > "${target}"
ln -s "${target}" "${dir}/link.jsonl"
printf '{"a":8}\n' > "${target_2}"
ln -s "${target_2}" "${dir}/link_2.jsonl"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE file_log (a UInt64) ENGINE = FileLog('${dir}/', 'JSONEachRow')
    SETTINGS poll_timeout_ms = 0, poll_directory_watch_events_backoff_init = 500, poll_directory_watch_events_backoff_max = 500"
mv "${target}" "${target}.old"
mv "${target_2}" "${target_2}.old"
${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE dst (a UInt64) ENGINE = MergeTree ORDER BY a;
    CREATE MATERIALIZED VIEW mv TO dst AS SELECT a FROM file_log WHERE throwIf(a = 0, 'zero record') = 0;
"
wait_for_file_state bad.jsonl stuck
wait_for_file_state link.jsonl stuck
# Before the next round opens the files again, the links still show their own errors.
${CLICKHOUSE_CLIENT} -q "SELECT file_name, last_exception LIKE '%Cannot open file%', last_exception LIKE '%zero record%'
    FROM system.filelog_files WHERE database = currentDatabase() AND table = 'file_log' ORDER BY file_name"
mv "${target}.old" "${target}"
start=$EPOCHSECONDS
until [ "$(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM dst")" = 1 ]; do
    if ((EPOCHSECONDS - start > 120)); then echo "Timeout waiting for the record of link.jsonl"; exit 1; fi
    sleep 0.1
done
wait_for_file_state link.jsonl consuming
${CLICKHOUSE_CLIENT} -q "SELECT file_name, state FROM system.filelog_files WHERE database = currentDatabase() AND table = 'file_log' ORDER BY file_name"
${CLICKHOUSE_CLIENT} -q "SELECT a FROM dst"

echo '-- a file recreated with a new inode gets the exception of the round that reads it'
# The old inode is still in use, so the new target gets another one. It is renamed into place, because a write to a
# symlink target is not a directory event: a target opened while still empty would not be read again.
printf '{"a":0}\n' > "${target_2}.new"
mv "${target_2}.new" "${target_2}"
start=$EPOCHSECONDS
until [ "$(${CLICKHOUSE_CLIENT} -q "SELECT last_exception LIKE '%zero record%' FROM system.filelog_files
    WHERE database = currentDatabase() AND table = 'file_log' AND file_name = 'link_2.jsonl'")" = 1 ]; do
    if ((EPOCHSECONDS - start > 120)); then echo "Timeout waiting for the exception of link_2.jsonl"; exit 1; fi
    sleep 0.1
done
new_inode=$(stat -L -c %i "${dir}/link_2.jsonl")
${CLICKHOUSE_CLIENT} -q "SELECT file_name, state, inode = ${new_inode}, current_offset FROM system.filelog_files
    WHERE database = currentDatabase() AND table = 'file_log' ORDER BY file_name"

${CLICKHOUSE_CLIENT} -q "DROP TABLE mv; DROP TABLE dst; DROP TABLE file_log"
rm -rf "${dir:?}" "${target}" "${target_2}" "${target_2}.old"
