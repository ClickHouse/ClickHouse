#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
# Tag no-fasttest: creates custom object-storage and cache disks
# Tag no-replicated-database: every replica would run the CREATE and mount the same disk root
# Tag no-shared-merge-tree: the parts found under the root are not the part set SharedMergeTree reads

# A `cache` disk can wrap an object storage disk with `read_only = true`, and the result is read-only as well.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The fuzzer would run copies of the queries on the same disks.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --ast_fuzzer_any_query=0 --ignore_drop_queries_probability=0"
# Reads fill the cache, also those of a CREATE and an ATTACH.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --enable_filesystem_cache=1 --read_from_filesystem_cache_if_exists_otherwise_bypass_cache=0"

name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
disk_path="${CLICKHOUSE_DISKS_FILES}/${name}/"

function storage_disk()
{
    echo "disk(name = '${name}_$1', $2 type = object_storage, object_storage_type = local,
        metadata_type = plain_rewritable, path = '${disk_path}')"
}

function cache_disk()
{
    echo "disk(name = '${name}_$1', type = cache, path = 'filesystem_caches/${name}_$1/', max_size = '100Mi', disk = $2)"
}

function create_writer()
{
    ${CLICKHOUSE_CLIENT} --query "CREATE TABLE writer (s String) ORDER BY ()
        SETTINGS table_disk = true, disk = $(storage_disk writer 'metadata_snapshot_enabled = false,')"
}

function create_reader()
{
    ${CLICKHOUSE_CLIENT} --query "CREATE TABLE $1 (s String) ORDER BY ()
        SETTINGS table_disk = true, refresh_parts_interval = 1, disk = $2" || exit 1
}

function read_table()
{
    ${CLICKHOUSE_CLIENT} --query_id="$2" --use_uncompressed_cache=0 --use_columns_cache=0 --use_query_cache=0 --enable_parallel_replicas=0 --query "SELECT s FROM $1 ORDER BY s"
}

# The writer publishes no metadata snapshot and runs no merges, so nothing but a reader could change the files below.
create_writer
${CLICKHOUSE_CLIENT} --query "SYSTEM STOP MERGES writer"
${CLICKHOUSE_CLIENT} --query "INSERT INTO writer VALUES ('first')"

function list_files() { find "${disk_path}" -type f -printf '%P %s %T@\n' | sort; }
files_before=$(list_files)

create_reader reader "$(cache_disk cached "$(storage_disk ro 'read_only = true,')")"

echo '-- the cached disk is read-only and has a cache'
${CLICKHOUSE_CLIENT} --query "
    SELECT replaceOne(name, '${name}_', ''), is_read_only, cache_path != '' FROM system.disks
    WHERE name IN ('${name}_ro', '${name}_cached') ORDER BY name"

echo '-- the second read is served from the cache'
read_table reader "${name}_1"
read_table reader "${name}_2"
${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} --query "
    SELECT ProfileEvents['CachedReadBufferReadFromCacheBytes'] > 0, ProfileEvents['CachedReadBufferReadFromSourceBytes']
    FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = '${name}_2' AND type = 'QueryFinish'"

echo '-- writes are refused'
${CLICKHOUSE_CLIENT} --query "INSERT INTO reader VALUES ('x')" 2>&1 | grep -o -m1 'TABLE_IS_PERMANENTLY_READ_ONLY'

echo '-- a cache on top of the cached disk'
create_reader reader2 "$(cache_disk cached2 "$(cache_disk cached "$(storage_disk ro 'read_only = true,')")")"
${CLICKHOUSE_CLIENT} --query "SELECT s FROM reader2"
${CLICKHOUSE_CLIENT} --query "SELECT is_read_only FROM system.disks WHERE name = '${name}_cached2'"

echo '-- the readers changed nothing in the storage'
${CLICKHOUSE_CLIENT} --query "DETACH TABLE reader SYNC"
${CLICKHOUSE_CLIENT} --query "ATTACH TABLE reader"
diff <(echo "${files_before}") <(list_files) && echo 'same files'

echo '-- a new part of the writer appears'
${CLICKHOUSE_CLIENT} --query "INSERT INTO writer VALUES ('second')"
for _ in {1..300}; do
    [ "$(${CLICKHOUSE_CLIENT} --query "SELECT count() FROM reader")" = "2" ] && break
    sleep 0.1
done
read_table reader "${name}_3"

${CLICKHOUSE_CLIENT} --query "DROP TABLE reader2 SYNC"
${CLICKHOUSE_CLIENT} --query "DROP TABLE reader SYNC"
${CLICKHOUSE_CLIENT} --query "DROP TABLE writer SYNC"

echo '-- a table created again in the same place reuses the paths of the files in its root, so they are not cached'
function recreate_writer()
{
    create_writer
    ${CLICKHOUSE_CLIENT} --query "INSERT INTO writer VALUES ('x')"
    ${CLICKHOUSE_CLIENT} --query "ALTER TABLE writer UPDATE s = '$1' WHERE 1 SETTINGS mutations_sync = 1"
}

function show_mutation()
{
    ${CLICKHOUSE_CLIENT} --query "SELECT mutation_id, command FROM system.mutations WHERE database = currentDatabase() AND table = 'reader'"
}

recreate_writer short
create_reader reader "$(cache_disk cached "$(storage_disk ro 'read_only = true,')")"
show_mutation
${CLICKHOUSE_CLIENT} --query "DETACH TABLE reader SYNC"
${CLICKHOUSE_CLIENT} --query "DROP TABLE writer SYNC"
recreate_writer longer_value
${CLICKHOUSE_CLIENT} --query "ATTACH TABLE reader"
show_mutation

${CLICKHOUSE_CLIENT} --query "DROP TABLE reader SYNC"
${CLICKHOUSE_CLIENT} --query "DROP TABLE writer SYNC"
