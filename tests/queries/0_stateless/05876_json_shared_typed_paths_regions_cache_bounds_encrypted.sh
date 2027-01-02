#!/usr/bin/env bash
# Tags: no-fasttest, no-random-detach
# no-fasttest: needs S3
# no-random-detach: the test counts the reads from the cache, which the reattachment changes.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# As 05455, on an encrypted disk over a cache: the decryption passes the bounds of the path's region down to the cache,
# shifted by the encryption header, so the cache keeps its file segments within the region. Both read paths: the default
# one, and the `ReaderExecutor` (`use_reader_executor`), which decrypts internally and resolves the cache on its own.
ALIGNMENT=$((1024 * 1024))

for storage in full packed; do
    cache_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_${storage}"
    if [ "$storage" = full ]; then full_part_storage_bytes=0; else full_part_storage_bytes=1073741824; fi

    $CLICKHOUSE_CLIENT -m -q "
    DROP TABLE IF EXISTS t_cache_bounds_encrypted_$storage;
    CREATE TABLE t_cache_bounds_encrypted_$storage (x UInt64, json JSON(SHARED a String, SHARED b String, SHARED c String))
    ENGINE = MergeTree ORDER BY x
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = $full_part_storage_bytes,
             object_typed_shared_data_serialization_version = 'v2',
             disk = disk(type = encrypted,
                         key = '1234567812345678',
                         path = '${cache_name}_encrypted/',
                         disk = disk(type = cache,
                                     max_size = '1Gi',
                                     max_file_segment_size = '40Mi',
                                     boundary_alignment = '1Mi',
                                     cache_on_write_operations = 0,
                                     path = '$cache_name',
                                     name = '$cache_name',
                                     disk = 's3_disk'));

    -- Regions of about 4 MB each, so that the region of b starts and ends away from the 1 MiB alignment.
    INSERT INTO t_cache_bounds_encrypted_$storage SELECT number, concat('{\"a\":\"', hex(randomString(500)), '\",\"b\":\"', hex(randomString(500)), '\",\"c\":\"', hex(randomString(500)), '\"}') FROM numbers(4000);
    "

    for reader in default executor; do
        if [ "$reader" = executor ]; then reader_settings=", use_reader_executor = 1, remote_filesystem_read_method = 'read'"; else reader_settings=""; fi

        $CLICKHOUSE_CLIENT -m -q "
        SYSTEM DROP FILESYSTEM CACHE '$cache_name';

        -- Both readers read the same table: no in-memory cache may serve the second one from the first one's read.
        -- One stream on one replica: with several, a stream can leave a file segment that another one downloads partly
        -- cached, and the injected split of the ranges also reads the key column.
        SET max_threads = 1, enable_parallel_replicas = 0, enable_filesystem_cache = 1, read_from_filesystem_cache_if_exists_otherwise_bypass_cache = 0, force_read_through_distributed_cache = 0,
            enable_reads_from_columns_cache = 0, use_uncompressed_cache = 0 $reader_settings;
        SELECT json.b FROM t_cache_bounds_encrypted_$storage FORMAT Null;
        "

        # The region of b is the only contiguous island of a file's cached segments with over 1 MiB downloaded, see 05455.
        # Each read of the region file also reads the encryption header at its start, a small segment of its own.
        $CLICKHOUSE_CLIENT -m -q "
        SELECT
            '$storage $reader',
            any(part_storage_type) FROM system.parts WHERE database = currentDatabase() AND table = 't_cache_bounds_encrypted_$storage' AND active;
        SELECT count() = 1, min(rb) % $ALIGNMENT != 0, (max(re) + 1) % $ALIGNMENT != 0
        FROM (
            SELECT min(b) AS rb, max(e) AS re, sum(downloaded) AS total
            FROM (
                SELECT key, file_segment_range_begin AS b, file_segment_range_end AS e, downloaded_size AS downloaded,
                       sum(if(file_segment_range_begin > prev_e + 1, 1, 0)) OVER (PARTITION BY key ORDER BY file_segment_range_begin) AS island
                FROM (
                    SELECT key, file_segment_range_begin, file_segment_range_end, downloaded_size,
                           lagInFrame(file_segment_range_end, 1, toUInt64(0)) OVER (PARTITION BY key ORDER BY file_segment_range_begin) AS prev_e
                    FROM system.filesystem_cache WHERE cache_name = '$cache_name')
            ) GROUP BY key, island HAVING total > $ALIGNMENT);
        "
    done

    $CLICKHOUSE_CLIENT -q "DROP TABLE t_cache_bounds_encrypted_$storage"
done

# The members of a packed part get no cache bounds, only their encryption header reads do: the cache aligns a member's
# reads as for any file, so the file segment of the first read of a small packed part spans the members next to it, and
# a read of another column creates no new segment. Both orders, so that one of them reads a member past the members
# read first.
cache_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_members"
$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS t_cache_bounds_encrypted_members;
CREATE TABLE t_cache_bounds_encrypted_members (x UInt64, y UInt64, z UInt64)
ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 1073741824,
         disk = disk(type = encrypted,
                     key = '1234567812345678',
                     path = '${cache_name}_encrypted/',
                     disk = disk(type = cache,
                                 max_size = '1Gi',
                                 max_file_segment_size = '40Mi',
                                 boundary_alignment = '1Mi',
                                 cache_on_write_operations = 0,
                                 path = '$cache_name',
                                 name = '$cache_name',
                                 disk = 's3_disk'));
INSERT INTO t_cache_bounds_encrypted_members SELECT number, number * 3, number * 7 FROM numbers(1000);
"

for reader in default executor; do
    if [ "$reader" = executor ]; then reader_settings=", use_reader_executor = 1, remote_filesystem_read_method = 'read'"; else reader_settings=""; fi
    for order in "y z" "z y"; do
        read -r first second <<< "$order"
        $CLICKHOUSE_CLIENT -m -q "
        SYSTEM DROP FILESYSTEM CACHE '$cache_name';
        SET enable_filesystem_cache = 1, read_from_filesystem_cache_if_exists_otherwise_bypass_cache = 0, force_read_through_distributed_cache = 0,
            enable_reads_from_columns_cache = 0, use_uncompressed_cache = 0 $reader_settings;
        SELECT $first FROM t_cache_bounds_encrypted_members FORMAT Null;
        CREATE TEMPORARY TABLE segments AS
            SELECT arraySort(groupArray((file_segment_range_begin, file_segment_range_end))) AS ranges FROM system.filesystem_cache WHERE cache_name = '$cache_name';
        SELECT $second FROM t_cache_bounds_encrypted_members FORMAT Null;
        SELECT 'members $reader $first $second',
            (SELECT any(part_storage_type) FROM system.parts WHERE database = currentDatabase() AND table = 't_cache_bounds_encrypted_members' AND active),
            length((SELECT ranges FROM segments)) > 0,
            (SELECT arraySort(groupArray((file_segment_range_begin, file_segment_range_end))) FROM system.filesystem_cache WHERE cache_name = '$cache_name')
                = (SELECT ranges FROM segments);
        "
    done
done

$CLICKHOUSE_CLIENT -q "DROP TABLE t_cache_bounds_encrypted_members"
