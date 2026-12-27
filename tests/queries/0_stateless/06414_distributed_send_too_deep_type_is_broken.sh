#!/usr/bin/env bash
# Tags: shard
# A queued file of a Distributed table whose Dynamic value has a type name the data type parser refuses
# with TOO_DEEP_AST is a broken file: it goes to `broken/` and the files after it are still delivered.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The parse depth limit of type names is 150 in debug and sanitizer builds and 300 in release builds;
# pick a depth whose name fails with TOO_DEEP_AST (not with the parser's own TOO_DEEP_RECURSION).
if $CLICKHOUSE_CLIENT -q "SELECT defaultValueOfTypeName(concat(repeat('Array(', 100), 'UInt8', repeat(')', 100))) FORMAT Null" 2>&1 | grep -q 'TOO_DEEP_AST'; then
    N=100
else
    N=200
fi

function flush_code()
{
    local out code origin _
    # A shard that refuses the first file of a batch closes the connection, so writing the rest of the batch
    # can fail with NETWORK_ERROR (210). The batch stays queued and the next flush sends it again.
    for _ in {1..10}; do
        out=$($CLICKHOUSE_CLIENT -q "SYSTEM FLUSH DISTRIBUTED $1" 2>&1)
        code=$(echo "$out" | sed -n 's/^Code: \([0-9]*\)\..*/\1/p' | head -n 1)
        [ "$code" = 210 ] || break
    done
    if [ -z "$code" ]; then
        echo "$1 ok"
        return
    fi
    origin=local
    if echo "$out" | grep -q 'Received from 127.0.0.2'; then
        origin=remote
    fi
    $CLICKHOUSE_CLIENT -q "SELECT '$1', errorCodeToName($code), '$origin'"
}

function run_case()
{
    local dist=$1 dst=$2 settings=$3 cluster=$4
    $CLICKHOUSE_CLIENT -q "
        CREATE TABLE $dst (d Dynamic) ENGINE = Memory;
        CREATE TABLE $dist (d Dynamic) ENGINE = Distributed($cluster, currentDatabase(), $dst, 1) SETTINGS $settings;
        SYSTEM STOP DISTRIBUTED SENDS $dist;
        -- RowBinary with binary-encoded types: the value Array(...N...(UInt8)) [[...7...]] is stored without type inference.
        -- Both inserts have the same form, so the batch sender puts the two files into one batch.
        INSERT INTO $dist SELECT d FROM format(RowBinary, 'd Dynamic', unhex(concat(repeat('1E', $N), '01', repeat('01', $N), '07')))
            SETTINGS distributed_foreground_insert = 0, prefer_localhost_replica = 0;
        INSERT INTO $dist SELECT d FROM format(RowBinary, 'd Dynamic', unhex('012A'))
            SETTINGS distributed_foreground_insert = 0, prefer_localhost_replica = 0;
    "
    flush_code "$dist"
    flush_code "$dist"
    $CLICKHOUSE_CLIENT -q "
        SELECT d FROM $dst;
        SELECT sum(data_files), sum(broken_data_files) FROM system.distribution_queue WHERE database = currentDatabase() AND table = '$dist';
        DROP TABLE $dist;
        DROP TABLE $dst;
    "
}

run_case dist dst "background_insert_batch = 0" test_shard_localhost
# The same through the batch sender.
run_case dist_batch dst_batch "background_insert_batch = 1, background_insert_split_batch_on_failure = 1" test_shard_localhost
# 127.0.0.2 is not a local address, so the file is sent compressed as it was written and the receiver raises TOO_DEEP_AST.
run_case dist_remote dst_remote "background_insert_batch = 0" test_cluster_two_shards
run_case dist_remote_batch dst_remote_batch "background_insert_batch = 1, background_insert_split_batch_on_failure = 1" test_cluster_two_shards
