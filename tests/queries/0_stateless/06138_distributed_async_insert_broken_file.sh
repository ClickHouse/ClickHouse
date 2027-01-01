#!/usr/bin/env bash
# Tags: shard
# Tag shard: the test inserts into shard 2 of test_cluster_two_shards, 127.0.0.2, and needs a server
# that listens on that second loopback address; without it the send fails with
# ALL_CONNECTION_TRIES_FAILED instead of the error of the damaged file.

# Test: a corrupted file of the distributed async insert queue has to be classified as a *broken*
# send. `isDistributedSendBroken` (src/Storages/Distributed/DistributedAsyncInsertHelpers.cpp)
# decides that from the error code alone, and `DistributedAsyncInsertDirectoryQueue::processFile`
# then moves the file into `broken/` instead of retrying it for ever. Source of the expected
# behaviour: the comment block above `isDistributedSendBroken` ("if there is something wrong with
# the file itself ... mark batch as broken") and `SYSTEM FLUSH DISTRIBUTED` in
# docs/en/sql-reference/statements/system.md, which sends the pending files synchronously and so
# reports the failure as the error of the query.
#
# Each case below damages one byte range of one queue file, so that the send fails with a different
# error code, and reads the error code name back from the failing `SYSTEM FLUSH DISTRIBUTED`. The
# observable consequence is in the last two queries: all four files ended up counted as broken,
# none is left pending, and not a single row reached the destination table. An ordinary (not broken)
# send failure leaves the file pending instead - that side is covered by
# 02537_distributed_losing_files_after_exception.
#
# Shard 2 of `test_cluster_two_shards` is 127.0.0.2, which `isLocalAddress`
# (src/Common/isLocalAddress.cpp) deliberately does not treat as a local address, so the connection
# to it has compression enabled (src/Interpreters/Cluster.cpp) and the file is sent as it was
# prepared, i.e. its compressed blocks are checked but not decoded and re-encoded.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE dst (key UInt64) ENGINE = Memory;
    -- background_insert_batch = 0 keeps one file per INSERT, sent on its own.
    CREATE TABLE dist (key UInt64) ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), dst, key)
        SETTINGS background_insert_batch = 0;
    -- Nothing may be sent before the file has been damaged.
    SYSTEM STOP DISTRIBUTED SENDS dist;
"

queue_path=$($CLICKHOUSE_CLIENT -q "SELECT data_paths[1] FROM system.tables WHERE database = currentDatabase() AND name = 'dist'")

function break_and_flush()
{
    # key = 1 picks the second shard of the cluster; one INSERT writes one file for it.
    $CLICKHOUSE_CLIENT --distributed_foreground_insert 0 --prefer_localhost_replica 0 -q "INSERT INTO dist VALUES (1)"

    python3 - "$(find "$queue_path" -maxdepth 2 -name '*.bin' | head -n 1)" "$1" <<'PY'
import struct
import sys

path, case = sys.argv[1], sys.argv[2]
data = bytearray(open(path, 'rb').read())


def read_varint(pos):
    result = shift = 0
    while True:
        byte = data[pos]
        pos += 1
        result |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return result, pos
        shift += 7


# DistributedSink::writeToShard writes a varint signature, the header as a string and the 16 byte
# CityHash128 of that header; the compressed blocks of the Native stream follow.
signature, pos = read_varint(0)
assert signature == 0xCAFEDACE, signature
header_size, pos = read_varint(pos)
header_end = pos + header_size + 16
# First compressed block: 16 byte checksum, then the method byte and the UInt32 compressed and
# decompressed sizes. Both sizes and the method byte are read before the checksum is validated.
method = header_end + 16

if case == 'signature':
    # A varint that is not DBMS_DISTRIBUTED_SIGNATURE_HEADER (src/Storages/Distributed/Defines.h).
    data[0] = 0
elif case == 'empty':
    # Nothing left to send after the header.
    del data[header_end:]
elif case == 'codec':
    # Not a compression method byte of src/Compression/CompressionInfo.h.
    data[method] = 0x7F
elif case == 'size':
    # Above DBMS_MAX_COMPRESSED_SIZE; the decompressed size is left alone.
    struct.pack_into('<I', data, method + 1, 0xFFFFFFFF)

open(path, 'wb').write(data)
PY

    code=$($CLICKHOUSE_CLIENT -q "SYSTEM FLUSH DISTRIBUTED dist" 2>&1 | sed -n 's/^Code: \([0-9]*\)\..*/\1/p' | head -n 1)
    $CLICKHOUSE_CLIENT -q "SELECT '$1', errorCodeToName($code)"
}

break_and_flush signature
break_and_flush empty
break_and_flush codec
break_and_flush size

$CLICKHOUSE_CLIENT -q "
    SELECT data_files, broken_data_files FROM system.distribution_queue
    WHERE database = currentDatabase() AND table = 'dist';
    SELECT count() FROM dst;
"
