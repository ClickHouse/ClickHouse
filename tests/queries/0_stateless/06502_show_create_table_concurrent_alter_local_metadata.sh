#!/usr/bin/env bash
# Tags: no-fasttest, long

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `ALTER` replaces the metadata file by rename: `SHOW CREATE TABLE` must read the whole old file or the whole new one.

DB="${CLICKHOUSE_DATABASE}_1"
LOG="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"

# The `db disk` CI jobs keep database metadata on an object storage, this test needs a local disk.
$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${DB} ENGINE = Atomic SETTINGS disk = 'default'"
$CLICKHOUSE_CLIENT -q "CREATE TABLE ${DB}.t (a UInt64) ENGINE = MergeTree ORDER BY a"

# The loops do not write to the query log: so many rows would delay `SYSTEM FLUSH LOGS` in other tests.
comment=''
for _ in {1..100}
do
    comment+='xxx'
    echo "ALTER TABLE ${DB}.t MODIFY COMMENT '${comment}' SETTINGS fsync_metadata = 0"
done | $CLICKHOUSE_BENCHMARK --log_queries 0 --delay 0 --timelimit 5 --concurrency 1 > "${LOG}.alter" 2>&1 || cat "${LOG}.alter" &

$CLICKHOUSE_BENCHMARK --log_queries 0 --delay 0 --timelimit 5 --concurrency 16 \
    --query "SHOW CREATE TABLE ${DB}.t FORMAT Null SETTINGS use_page_cache_for_local_disks = 0, use_reader_executor = 0" \
    > "${LOG}.show" 2>&1 || cat "${LOG}.show"

wait

$CLICKHOUSE_CLIENT -q "DROP DATABASE ${DB}"
rm -f "${LOG}.alter" "${LOG}.show"
