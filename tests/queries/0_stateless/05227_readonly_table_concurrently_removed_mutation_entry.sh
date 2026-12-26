#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-shared-merge-tree, no-replicated-database, no-random-detach
# Tag no-fasttest: requires S3
# Tag no-parallel: uses a server-wide failpoint that pauses the loading of mutations of every MergeTree table
# Tag no-shared-merge-tree: does not support replication
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-random-detach: the reattachment waits for the query paused on a fail point

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./mergetree_mutations.lib
. "$CUR_DIR"/mergetree_mutations.lib

# A readonly table over the directory of a live table (`table_disk` on the same endpoint) does not own the mutation
# entries there: the live table removes one at any moment, also between the listing and the read while the readonly
# table loads. The readonly table is then constructed again from the reloaded metadata of the disk, so the first
# `CREATE` succeeds.

endpoint="http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/"
# `metadata_snapshot_write_delay_ms = 0`: the writer rewrites the snapshot right after every commit, so the readonly disks see the latest state.
disk_args="type = s3_plain_rewritable, endpoint = '${endpoint}', access_key_id = clickhouse, secret_access_key = clickhouse, enable_hard_links = 1, metadata_snapshot_write_delay_ms = 0"
# A readonly disk keeps the listing it loaded, so a rerun in the same database must not reuse the disk of an earlier run.
disk_suffix="$(date +%s%N)"
failpoint="storage_merge_tree_load_mutations_pause_before_read"
failpoint_after_read="storage_merge_tree_load_mutations_pause_after_failed_read"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT ${failpoint}" 2>/dev/null
    ${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT ${failpoint_after_read}" 2>/dev/null
}
trap cleanup EXIT

# Creates the readonly table $1 on the disk of the readonly table $2 (default: its own disk).
function create_reader()
{
    ${CLICKHOUSE_CLIENT} --query "
    SET ast_fuzzer_any_query = 0;
    CREATE TABLE $1 (key Int32, value String) ENGINE = MergeTree ORDER BY key
    SETTINGS table_disk = 1, disk = disk(readonly = true, name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_${2:-$1}_${disk_suffix}', ${disk_args})
    "
}

# Creates the readonly table $1 in the background and waits until it has listed the entries and is about to read one.
function start_reader()
{
    ${CLICKHOUSE_CLIENT} --query "SYSTEM ENABLE FAILPOINT ${failpoint}"
    reader_log="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_$1.log"
    create_reader "$1" > "${reader_log}" 2>&1 &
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
DROP TABLE IF EXISTS reader2 SYNC;
DROP TABLE IF EXISTS reader3 SYNC;
DROP TABLE IF EXISTS reader4 SYNC;

CREATE TABLE writer (key Int32, value String) ENGINE = MergeTree ORDER BY key
SETTINGS table_disk = 1, disk = disk(name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_writer', ${disk_args});

INSERT INTO writer SELECT number, toString(number) FROM numbers(100);
DELETE FROM writer WHERE key < 10 SETTINGS lightweight_delete_mode = 'alter_update', lightweight_deletes_sync = 2;

SYSTEM STOP MERGES writer;
ALTER TABLE writer UPDATE value = concat(value, '!') WHERE 1 SETTINGS mutations_sync = 0;
"

echo '-- the mutation of the live table is pending'
${CLICKHOUSE_CLIENT} --query "SELECT count(), countIf(is_done) FROM system.mutations WHERE database = currentDatabase() AND table = 'writer'"

echo '-- the live table kills the pending mutation while the readonly table loads'
start_reader reader
${CLICKHOUSE_CLIENT} --query "KILL MUTATION WHERE database = currentDatabase() AND table = 'writer' AND NOT is_done SYNC FORMAT Null"
finish_reader

${CLICKHOUSE_CLIENT} -m --query "
SELECT count(), countIf(endsWith(value, '!')) FROM reader;
SELECT count(), countIf(is_done) FROM system.mutations WHERE database = currentDatabase() AND table = 'reader';
"

echo '-- the live table finishes a mutation and removes its entry while the readonly table loads'
${CLICKHOUSE_CLIENT} --query "ALTER TABLE writer UPDATE value = concat(value, '!') WHERE 1 SETTINGS mutations_sync = 0"
mutation_id=$(${CLICKHOUSE_CLIENT} --query "SELECT mutation_id FROM system.mutations WHERE database = currentDatabase() AND table = 'writer' AND NOT is_done")

start_reader reader2
${CLICKHOUSE_CLIENT} --query "SYSTEM START MERGES writer"
wait_for_mutation writer "${mutation_id}"
${CLICKHOUSE_CLIENT} --query "KILL MUTATION WHERE database = currentDatabase() AND table = 'writer' AND mutation_id = '${mutation_id}' SYNC FORMAT Null"
finish_reader

${CLICKHOUSE_CLIENT} -m --query "
SELECT count(), countIf(endsWith(value, '!')) FROM reader2;
SELECT count(), countIf(is_done) FROM system.mutations WHERE database = currentDatabase() AND table = 'reader2';
"

echo '-- another table on the same disk reloads its metadata after the readonly table failed to read the removed entry'
${CLICKHOUSE_CLIENT} -m --query "
SYSTEM STOP MERGES writer;
ALTER TABLE writer UPDATE value = concat(value, '?') WHERE 1 SETTINGS mutations_sync = 0;
"
start_reader reader3
${CLICKHOUSE_CLIENT} --query "SYSTEM ENABLE FAILPOINT ${failpoint_after_read}"
${CLICKHOUSE_CLIENT} --query "KILL MUTATION WHERE database = currentDatabase() AND table = 'writer' AND NOT is_done SYNC FORMAT Null"
${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT ${failpoint}"
${CLICKHOUSE_CLIENT} --query "SYSTEM WAIT FAILPOINT ${failpoint_after_read} PAUSE"
create_reader reader4 reader3
${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT ${failpoint_after_read}"
wait ${reader_pid} && echo 'the readonly table attached' || cat "${reader_log}"

${CLICKHOUSE_CLIENT} -m --query "
SELECT count(), countIf(endsWith(value, '?')) FROM reader3;
SELECT count(), countIf(is_done) FROM system.mutations WHERE database = currentDatabase() AND table = 'reader3';

SET ignore_drop_queries_probability = 0;
DROP TABLE reader SYNC;
DROP TABLE reader2 SYNC;
DROP TABLE reader3 SYNC;
DROP TABLE reader4 SYNC;
DROP TABLE writer SYNC;
"
