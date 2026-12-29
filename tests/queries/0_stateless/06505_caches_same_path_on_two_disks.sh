#!/usr/bin/env bash
# Tags: no-fasttest, no-shared-merge-tree, no-distributed-cache, no-replicated-database
# Tag no-fasttest: requires S3 and Azure
# Tag no-shared-merge-tree: does not support replication
# Tag no-distributed-cache: Not supported auth type
# Tag no-replicated-database: plain rewritable should not be shared between replicas

# Two disks can have different files with the same path, and a read from one disk must not return the cached data of the
# other one. The cache disks have the same `path`, so they share one filesystem cache. The uncompressed cache is shared too.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The random values of these settings would disable or bypass the cache.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --enable_filesystem_cache=1 --read_from_filesystem_cache_if_exists_otherwise_bypass_cache=0 --use_uncompressed_cache=0"

name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
dir="${CLICKHOUSE_TMP}/${name}"
url="http://localhost:11111/test/${name}"
rm -rf "$dir"
trap 'rm -rf "$dir"' EXIT

function cache_over()
{
    echo "disk(type = cache, name = '${name}_$1', path = '${name}/', max_size = '100Mi', disk = $2)"
}

# Without the delay the reader sees the snapshot of the metadata right after every change of the writer.
function azure_disk()
{
    echo "disk(type = object_storage, object_storage_type = azure_blob_storage, metadata_type = plain_rewritable, $2
        metadata_snapshot_write_delay_ms = 0,
        endpoint = 'http://localhost:10000/devstoreaccount1/c$1-${name//_/-}/data',
        account_name = 'devstoreaccount1',
        account_key = 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==')"
}

for i in 1 2
do
    mkdir -p "$dir/web_$i"
    table_path=$(${CLICKHOUSE_LOCAL} --path "$dir/$i" -q "
        CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x;
        INSERT INTO t VALUES ($i);
        SELECT data_paths[1] FROM system.tables WHERE database = currentDatabase() AND name = 't'")
    ${CLICKHOUSE_BINARY} static-files-disk-uploader --metadata-path "$table_path" --output-dir "$dir/web_$i" > /dev/null 2>&1
    (cd "$dir/web_$i"/*/*/ && find . -type f -exec curl -sS --fail -o /dev/null --upload-file {} "$url/$i/{}" \;)

    ${CLICKHOUSE_CLIENT} -q "
        CREATE TABLE web_$i (x UInt64) ENGINE = MergeTree ORDER BY x
        SETTINGS table_disk = 1, disk = $(cache_over "web_$i" "disk(type = web, endpoint = '$url/$i/')");

        CREATE TABLE azure_writer_$i (x UInt64, y UInt64) ENGINE = MergeTree ORDER BY x
        SETTINGS table_disk = 1, disk = $(azure_disk "$i");
        INSERT INTO azure_writer_$i VALUES (1, 0);
        ALTER TABLE azure_writer_$i UPDATE y = $i WHERE 1 SETTINGS mutations_sync = 1;

        CREATE TABLE azure_$i (x UInt64, y UInt64) ENGINE = MergeTree ORDER BY x
        SETTINGS table_disk = 1, disk = $(cache_over "azure_$i" "$(azure_disk "$i" 'readonly = 1,')");"
done

echo '-- the same part name on two web servers'
${CLICKHOUSE_CLIENT} -q "SELECT * FROM web_1; SELECT * FROM web_2"

echo '-- the same with the uncompressed cache'
${CLICKHOUSE_CLIENT} -q "SELECT * FROM web_1 SETTINGS use_uncompressed_cache = 1; SELECT * FROM web_2 SETTINGS use_uncompressed_cache = 1"

echo '-- the same mutation name in two Azure containers'
${CLICKHOUSE_CLIENT} -q "
    SELECT table, command FROM system.mutations WHERE database = currentDatabase() AND table IN ('azure_1', 'azure_2') ORDER BY table"

${CLICKHOUSE_CLIENT} -q "DROP TABLE web_1; DROP TABLE web_2; DROP TABLE azure_1; DROP TABLE azure_2; DROP TABLE azure_writer_1 SYNC; DROP TABLE azure_writer_2 SYNC"
