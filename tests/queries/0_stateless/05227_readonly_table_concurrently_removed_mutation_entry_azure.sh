#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-shared-merge-tree, no-distributed-cache, no-replicated-database
# Tag no-fasttest: requires Azure
# Tag no-parallel: uses a server-wide failpoint that pauses the loading of mutations of every MergeTree table
# Tag no-shared-merge-tree: does not support replication
# Tag no-distributed-cache: Not supported auth type
# Tag no-replicated-database: plain rewritable should not be shared between replicas

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The same as 05227_readonly_table_concurrently_removed_mutation_entry, on Azure: the live table kills a pending
# mutation while a readonly table over its directory loads, and the first `CREATE` of the readonly table succeeds.

# The name of the test is too long for an Azure container name (at most 63 characters), the database is unique.
container="cont-$(echo "${CLICKHOUSE_DATABASE}" | tr _ -)"
disk_args="type = object_storage, metadata_type = plain_rewritable, enable_hard_links = 1, object_storage_type = azure_blob_storage,
    endpoint = 'http://localhost:10000/devstoreaccount1/${container}/plain-tables', account_name = 'devstoreaccount1',
    account_key = 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==',
    metadata_snapshot_write_delay_ms = 0"
# A readonly disk keeps the listing it loaded, so a rerun in the same database must not reuse the disk of an earlier run.
disk_suffix="$(date +%s%N)"
failpoint="storage_merge_tree_load_mutations_pause_before_read"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT ${failpoint}" 2>/dev/null
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} -m --query "
SET ast_fuzzer_any_query = 0, ignore_drop_queries_probability = 0;
DROP TABLE IF EXISTS writer SYNC;
DROP TABLE IF EXISTS reader SYNC;

CREATE TABLE writer (key Int32, value String) ENGINE = MergeTree ORDER BY key
SETTINGS table_disk = 1, disk = disk(name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_writer', ${disk_args});

INSERT INTO writer SELECT number, toString(number) FROM numbers(100);

SYSTEM STOP MERGES writer;
ALTER TABLE writer UPDATE value = concat(value, '!') WHERE 1 SETTINGS mutations_sync = 0;
"

${CLICKHOUSE_CLIENT} --query "SYSTEM ENABLE FAILPOINT ${failpoint}"
reader_log="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_reader.log"
${CLICKHOUSE_CLIENT} --query "
SET ast_fuzzer_any_query = 0;
CREATE TABLE reader (key Int32, value String) ENGINE = MergeTree ORDER BY key
SETTINGS table_disk = 1, disk = disk(readonly = true, name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_reader_${disk_suffix}', ${disk_args})
" > "${reader_log}" 2>&1 &
reader_pid=$!
${CLICKHOUSE_CLIENT} --query "SYSTEM WAIT FAILPOINT ${failpoint} PAUSE"

${CLICKHOUSE_CLIENT} --query "KILL MUTATION WHERE database = currentDatabase() AND table = 'writer' AND NOT is_done SYNC FORMAT Null"
${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT ${failpoint}"
wait ${reader_pid} && echo 'the readonly table attached' || cat "${reader_log}"

${CLICKHOUSE_CLIENT} -m --query "
SELECT count(), countIf(endsWith(value, '!')) FROM reader;
SELECT count(), countIf(is_done) FROM system.mutations WHERE database = currentDatabase() AND table = 'reader';

SET ignore_drop_queries_probability = 0;
DROP TABLE reader SYNC;
DROP TABLE writer SYNC;
"
