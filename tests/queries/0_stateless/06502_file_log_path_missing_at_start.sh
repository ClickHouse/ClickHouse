#!/usr/bin/env bash
# A `FileLog` table whose file or directory is missing when the server starts waits for it and reads it once it appears.
# `clickhouse-local` loads the tables of `--path` like a server start does; an `ATTACH` query throws if the path is missing.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORKING_DIR="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${WORKING_DIR}"
mkdir -p "${WORKING_DIR}"
cd "${WORKING_DIR}" || exit 1

LOCAL="${CLICKHOUSE_LOCAL} --path ${WORKING_DIR}/data"

# Queries that end the script with an exception once `dst` has $1 rows, or do nothing for 60 seconds.
function wait_for_rows()
{
    for _ in {1..120}
    do
        echo "SELECT throwIf((SELECT count() FROM db.dst) >= $1, 'Arrived') FORMAT Null; SELECT sleep(0.5) FORMAT Null;"
    done
}

mkdir dir glob
echo '{"a":1}' | tee single.log dir/app.log glob/app.log > /dev/null

SETTINGS="SETTINGS poll_directory_watch_events_backoff_init = 100, poll_directory_watch_events_backoff_max = 500"
$LOCAL -q "
CREATE DATABASE db;
CREATE TABLE db.dst (t String, a UInt64) ENGINE = MergeTree ORDER BY (t, a);
CREATE TABLE db.single (a UInt64) ENGINE = FileLog('single.log', 'JSONEachRow') ${SETTINGS};
CREATE TABLE db.dir (a UInt64) ENGINE = FileLog('dir', 'JSONEachRow') ${SETTINGS};
CREATE TABLE db.glob (a UInt64) ENGINE = FileLog('glob/*.log', 'JSONEachRow') ${SETTINGS};
CREATE MATERIALIZED VIEW db.mv_single TO db.dst AS SELECT 'single' AS t, a FROM db.single;
CREATE MATERIALIZED VIEW db.mv_dir TO db.dst AS SELECT 'dir' AS t, a FROM db.dir;
CREATE MATERIALIZED VIEW db.mv_glob TO db.dst AS SELECT 'glob' AS t, a FROM db.glob;
$(wait_for_rows 3)
" < /dev/null 2> /dev/null

mkdir away
mv single.log dir glob away/

$LOCAL -q "
DESCRIBE TABLE db.single FORMAT Null;
DESCRIBE TABLE db.dir FORMAT Null;
DESCRIBE TABLE db.glob FORMAT Null;
SELECT 1 INTO OUTFILE 'started';
$(wait_for_rows 6)
" < /dev/null > /dev/null 2>&1 &

for _ in {1..600}
do
    [ -e started ] && break
    sleep 0.1
done

# The file and the directory of the glob are new, `dir` is the same directory with one more row.
mkdir new
echo '{"a":2}' | tee new/app.log new.log > /dev/null
echo '{"a":2}' >> away/dir/app.log
mv new.log single.log
mv away/dir dir
mv new glob
wait

# Without the files, so that this start does not read them.
rm -r single.log dir glob
$LOCAL -q "SELECT t, arraySort(groupArray(a)) FROM db.dst GROUP BY t ORDER BY t" < /dev/null 2> /dev/null

cd "${CUR_DIR}" || exit 1
rm -rf "${WORKING_DIR}"
