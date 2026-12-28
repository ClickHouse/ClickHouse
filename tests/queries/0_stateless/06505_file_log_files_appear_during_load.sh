#!/usr/bin/env bash

# A file that appears in the directory of a `FileLog` table while the table is created is read, and only once.
# See https://github.com/ClickHouse/ClickHouse/issues/147632

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

data_dir=${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}
rm -rf "${data_dir:?}"
mkdir -p "${data_dir}/logs"

function cleanup()
{
    touch "${data_dir}/stop"
    wait
    rm -rf "${data_dir:?}"
}
trap cleanup EXIT

# The glob of the tables excludes these files. They only make the listing of the directory longer.
(cd "${data_dir}/logs" && touch {1..1000}.txt)

# Every 2 ms moves a file with the next number into the directory. Leaves the last number in `count`.
python3 -c '
import os, sys, time

os.chdir(sys.argv[1])
n = 0
while n < 1000 and not os.path.exists("stop"):
    n += 1
    with open("tmp", "w") as f:
        f.write(f"{n}\n")
    os.rename("tmp", f"logs/{n}.log")
    time.sleep(0.002)
with open("count", "w") as f:
    f.write(str(n))
' "${data_dir}" &

for _ in {1..300}; do
    [[ -e "${data_dir}/logs/1.log" ]] && break
    sleep 0.1
done

function insert_query()
{
    echo "INSERT INTO dst SELECT $1, a FROM file_log_$1 SETTINGS stream_like_engine_allow_direct_select = 1;"
}

# Each table is read right after it was loaded: the event of a file that the listing has found must not come later than
# that, or the file is read again.
{
    echo "CREATE TABLE dst (t UInt8, a UInt64) ENGINE = MergeTree ORDER BY (t, a);"
    for t in {1..10}; do
        echo "CREATE TABLE file_log_${t} (a UInt64) ENGINE = FileLog('${data_dir}/logs/*.log', 'CSV') SETTINGS poll_timeout_ms = 10;"
        insert_query "${t}"
    done
} | ${CLICKHOUSE_CLIENT}

touch "${data_dir}/stop"
wait
files=$(< "${data_dir}/count")

SECONDS=0
while [[ $(${CLICKHOUSE_CLIENT} --query "SELECT count() FROM dst") -lt $((10 * files)) && ${SECONDS} -lt 60 ]]; do
    for t in {1..10}; do insert_query "${t}"; done | ${CLICKHOUSE_CLIENT}
    sleep 0.5
done

${CLICKHOUSE_CLIENT} --query "
    SELECT t, if(count() = ${files} AND uniqExact(a) = ${files}, 'OK', format('{} rows, {} files of {}', count(), uniqExact(a), ${files}))
    FROM dst GROUP BY t ORDER BY t"

for t in {1..10}; do echo "DROP TABLE file_log_${t};"; done | ${CLICKHOUSE_CLIENT}
${CLICKHOUSE_CLIENT} --query "DROP TABLE dst"
