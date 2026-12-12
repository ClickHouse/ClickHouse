#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-shared-merge-tree, no-replicated-database
# Tag no-fasttest: requires S3
# Tag no-parallel: uses a server-wide failpoint that pauses the loading of mutations of every MergeTree table
# Tag no-shared-merge-tree: does not support replication
# Tag no-replicated-database: plain rewritable should not be shared between replicas

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A readonly disk loads the metadata snapshot that the live table rewrites `metadata_snapshot_write_delay_ms` after a
# change, so it still lists a mutation entry that the live table removed while the readonly table was loading it, until
# the snapshot is rewritten. The first `CREATE` of the readonly table succeeds anyway.

endpoint="http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/"
disk_args="type = s3_plain_rewritable, endpoint = '${endpoint}', access_key_id = clickhouse, secret_access_key = clickhouse, enable_hard_links = 1, metadata_snapshot_write_delay_ms = 4000"
# A readonly disk keeps the listing it loaded, so a rerun in the same database must not reuse the disk of an earlier run.
disk_suffix="$(date +%s%N)"
failpoint="storage_merge_tree_load_mutations_pause_before_read"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT ${failpoint}" 2>/dev/null
}
trap cleanup EXIT

# Creates the readonly table $1 in the background and waits until it has listed the entries and is about to read one.
function start_reader()
{
    ${CLICKHOUSE_CLIENT} --query "SYSTEM ENABLE FAILPOINT ${failpoint}"
    reader_log="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_$1.log"
    ${CLICKHOUSE_CLIENT} --query "
    SET ast_fuzzer_any_query = 0;
    CREATE TABLE $1 (key Int32, value String) ENGINE = MergeTree ORDER BY key
    SETTINGS table_disk = 1, disk = disk(readonly = true, name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1_${disk_suffix}', ${disk_args})
    " > "${reader_log}" 2>&1 &
    reader_pid=$!
    ${CLICKHOUSE_CLIENT} --query "SYSTEM WAIT FAILPOINT ${failpoint} PAUSE"
}

function finish_reader()
{
    ${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT ${failpoint}"
    wait ${reader_pid} && echo 'the readonly table attached' || cat "${reader_log}"
}

${CLICKHOUSE_CLIENT} -m --query "
SET ast_fuzzer_any_query = 0, ignore_drop_queries_probability = 0;
DROP TABLE IF EXISTS writer SYNC;
DROP TABLE IF EXISTS reader SYNC;
DROP TABLE IF EXISTS probe SYNC;

CREATE TABLE writer (key Int32, value String) ENGINE = MergeTree ORDER BY key
SETTINGS table_disk = 1, disk = disk(name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_writer', ${disk_args});

INSERT INTO writer SELECT number, toString(number) FROM numbers(100);
SYSTEM STOP MERGES writer;
ALTER TABLE writer UPDATE value = concat(value, '!') WHERE 1 SETTINGS mutations_sync = 0;
"

# Wait until the snapshot lists the pending entry: when the snapshot exists, a readonly disk loads only the snapshot.
snapshot_lists_entry=0
for _ in $(seq 1 150); do
    snapshot=$(${CLICKHOUSE_CLIENT} --query "SELECT count() FROM s3('${endpoint}__meta/snapshot*', 'clickhouse', 'clickhouse', 'One')" 2>/dev/null)
    if [ "${snapshot}" = "1" ]; then
        probe=$(${CLICKHOUSE_CLIENT} -m --query "
        SET ignore_drop_queries_probability = 0, ast_fuzzer_any_query = 0;
        CREATE TABLE probe (key Int32, value String) ENGINE = MergeTree ORDER BY key
        SETTINGS table_disk = 1, disk = disk(readonly = true, name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_probe_${disk_suffix}', ${disk_args});
        SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'probe';
        DROP TABLE probe SYNC;
        ")
        if [ "${probe}" = "1" ]; then
            snapshot_lists_entry=1
            break
        fi
    fi
    sleep 0.2
done
[ "${snapshot_lists_entry}" = "1" ] || echo 'the snapshot does not list the pending mutation entry'

start_reader reader
${CLICKHOUSE_CLIENT} --query "KILL MUTATION WHERE database = currentDatabase() AND table = 'writer' AND NOT is_done SYNC FORMAT Null"
finish_reader

${CLICKHOUSE_CLIENT} -m --query "
SELECT count(), countIf(endsWith(value, '!')) FROM reader;
SELECT count(), countIf(is_done) FROM system.mutations WHERE database = currentDatabase() AND table = 'reader';

SET ignore_drop_queries_probability = 0;
DROP TABLE reader SYNC;
DROP TABLE writer SYNC;
"
