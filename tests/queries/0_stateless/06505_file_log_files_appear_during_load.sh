#!/usr/bin/env bash

# A file that appears in the directory of a `FileLog` table while the table is created is read, and only once.
# See https://github.com/ClickHouse/ClickHouse/issues/147632

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

data_dir=${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}
rm -rf "${data_dir:?}"
trap 'wait; rm -rf "${data_dir:?}"' EXIT

function query()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&stream_like_engine_allow_direct_select=1" --data-binary "$1"
}

function read_table()
{
    query "INSERT INTO dst SELECT $1, a FROM file_log_$1"
}

# The table is read right after it was loaded: the event of a file that the listing has found must not come later than
# that, or the file is read again.
function create_and_read_table()
{
    query "CREATE TABLE file_log_$1 (a UInt64) ENGINE = FileLog('${data_dir}/$1/*.log', 'CSV') SETTINGS poll_timeout_ms = 10"
    read_table "$1"
}

query "CREATE TABLE dst (t UInt8, a UInt64) ENGINE = MergeTree ORDER BY (t, a)"

files=()
for t in {1..4}; do
    mkdir -p "${data_dir}/${t}"
    # The glob of the table excludes these files. They only make the listing of the directory longer.
    (cd "${data_dir}/${t}" && touch {1..3000}.txt)

    create_and_read_table "${t}" &
    # Meanwhile files are moved into the directory. There is a limit because every read of the table visits all of them.
    for n in {1..50}; do
        kill -0 $! 2>/dev/null || break
        echo "${n}" > "${data_dir}/tmp"
        mv "${data_dir}/tmp" "${data_dir}/${t}/${n}.log"
        files[t]=${n}
    done
    wait
done

SECONDS=0
while [[ $(query "SELECT count() FROM dst") -lt $((files[1] + files[2] + files[3] + files[4])) && ${SECONDS} -lt 60 ]]; do
    for t in {1..4}; do read_table "${t}"; done
    sleep 0.5
done

for t in {1..4}; do
    query "
        SELECT ${t}, if(count() = ${files[t]} AND uniqExact(a) = ${files[t]}, 'OK', format('{} rows, {} files of {}', count(), uniqExact(a), ${files[t]}))
        FROM dst WHERE t = ${t}"
    query "DROP TABLE file_log_${t}"
done
query "DROP TABLE dst"
