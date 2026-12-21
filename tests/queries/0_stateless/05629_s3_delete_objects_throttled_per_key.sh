#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DISK_NAME="${CLICKHOUSE_DATABASE}_05629_throttled_s3"
RATE=5

# One wide part in the full (one blob per file) storage: `min_bytes_for_full_part_storage` is pinned
# because the test runner randomizes it, and a packed part is a single blob. A single part also
# rules out a background merge changing the number of blobs before they are counted.
${CLICKHOUSE_CLIENT} --multiline -q "
CREATE TABLE t_throttled_delete (a UInt64, b String, c Float64) ENGINE = MergeTree ORDER BY a
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, disk = disk(
    name = '${DISK_NAME}',
    type = 's3',
    endpoint = 'http://localhost:11111/test/05629/${CLICKHOUSE_DATABASE}/',
    access_key_id = 'clickhouse',
    secret_access_key = 'clickhouse',
    metadata_type = 'local',
    s3_max_put_rps = ${RATE},
    s3_max_put_burst = 1);

INSERT INTO t_throttled_delete SELECT number, toString(number), number FROM numbers(10);
"

blobs=$(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.remote_data_paths WHERE disk_name = '${DISK_NAME}'")

# The drop only queues the blobs, and the background cleanup removes them with a few `DeleteObjects`
# requests, so the wait for the cleanup is timed. Counted per key, the requests cost about `blobs`
# tokens of a bucket that holds one, so the removal has to wait for about (blobs - 1) / RATE seconds.
# Counted per request, as before, it costs a few tokens and finishes almost at once. The bound is half
# of the per-key wait: far above the per-request time, and tolerant to the blobs that are removed
# outside the batched requests and to tokens accrued in between.
${CLICKHOUSE_CLIENT} -q "DROP TABLE t_throttled_delete SYNC"
start_ms=$(${CLICKHOUSE_CLIENT} -q "SELECT toUnixTimestamp64Milli(now64(3))")
${CLICKHOUSE_CLIENT} -q "SYSTEM WAIT BLOBS CLEANUP '${DISK_NAME}'"
end_ms=$(${CLICKHOUSE_CLIENT} -q "SELECT toUnixTimestamp64Milli(now64(3))")

echo "enough blobs: $(( blobs >= 10 ))"
min_ms=$(( (blobs - 1) * 1000 / RATE / 2 ))
elapsed_ms=$(( end_ms - start_ms ))
if (( elapsed_ms >= min_ms )); then
    echo "removal throttled per key: 1"
else
    echo "removal throttled per key: 0 (${blobs} blobs removed in ${elapsed_ms} ms, expected at least ${min_ms} ms)"
fi
