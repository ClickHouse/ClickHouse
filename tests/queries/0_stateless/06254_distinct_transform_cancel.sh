#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-random-merge-tree-settings, no-parallel-replicas
# Tag no-parallel: the test parks a query on a server-global PAUSEABLE failpoint, so a concurrent
#   instance would consume this one's pause and release the query early.
# Tag no-fasttest: a fail point is server-global state that fires in every concurrently running
#   query, so this test must not run in the fast test together with others.
# Tag no-random-merge-tree-settings: the fixtures pin wide parts on purpose, so that a background
#   merge cannot change how the data is split into chunks.
# Tag no-parallel-replicas: a remote replica may run the transform, and its markers are lost once
#   the initial query is killed.
#
# `DistinctTransform` must observe a `KILL QUERY` inside every chunk-processing poll site instead of
# finishing the chunk first: in the bulk hash loops (with and without a mask), while building the
# `LowCardinality` mask, while intersecting the mask with the `NULL`-key mask, while marking
# `LowCardinality` `NULL` rows, and while scanning the `NULL` map. The key preparation is done per
# polled row batch as well, so a composite fixed-width key cannot delay cancellation by packing the
# whole chunk first.
#
# The failpoint replaces timing: it parks the query inside a poll site, so a `KILL QUERY` issued
# while it is parked must be observed right there. Every cancellation bail-out logs its own distinct
# TEST-level message. For a single-stream query the exact marker sequence is checked; the set-fill
# cases run one `DistinctTransform` per partition stream and check the sorted unique marker set, so
# several streams observing the same cancellation are accepted while any marker from a later work
# phase is rejected.
#
# `--send_logs_level=test` is required because these are TEST-level messages. The server drains the
# log queue to the client before sending the exception, so the markers arrive on stderr.
#
# The test queries never produce a sorted stream, so the planner uses the regular
# `DistinctTransform`. The set-fill tables use wide parts (`min_rows_for_wide_part = 0,
# min_bytes_for_wide_part = 0`) and have one large and one tiny partition: the large partition
# parks on the failpoint, while the tiny stream finishes before the kill and does not add markers.
# Every setting that gates the preliminary-distinct set-fill path is pinned in the query's own
# SETTINGS clause so randomization of `tests/clickhouse-test` cannot disable it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WIDE_PART="min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0"

# The runner passes `--send_logs_level=<server_logs_level>`; replace it instead of appending a
# second one, because multi-token expansion may prefer the first occurrence.
if [ -n "${CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL:-}" ]; then
    CLICKHOUSE_CLIENT_TEST_LOGS=${CLICKHOUSE_CLIENT//--send_logs_level=${CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL}/--send_logs_level=test}
else
    CLICKHOUSE_CLIENT_TEST_LOGS="${CLICKHOUSE_CLIENT} --send_logs_level=test"
fi

FAILED=0
TABLES="distinct_lc distinct_null_keys distinct_null_keys_lc"
FAILPOINTS="distinct_transform_pause distinct_transform_null_pause distinct_transform_lc_pause"

cleanup()
{
    for fp in $FAILPOINTS; do
        $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $fp" 2>/dev/null ||:
    done
    wait 2>/dev/null ||:
    for table in $TABLES; do
        $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS ${CLICKHOUSE_DATABASE}.$table" 2>/dev/null ||:
    done
}
trap cleanup EXIT

extract_markers()
{
    sed -n \
        -e 's/^.*DistinctSetFilter: \(Cancelled.*\)$/\1/p' \
        -e 's/^.*DistinctTransform: \(Cancelled.*\)$/\1/p' \
        "$1"
}

# run_case <name> <failpoint> <oracle: exact|unique> <expected markers> <query>
#
# Arms the failpoint, runs the query in the background, waits until it is parked, kills it,
# releases it, and checks that it ended with `QUERY_WAS_CANCELLED` after logging the expected
# marker sequence (or sorted unique marker set for `unique`).
run_case()
{
    local name="$1"
    local failpoint="$2"
    local oracle="$3"
    local expected="$4"
    local query="$5"
    local query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_${name}"
    local err="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_${name}.err"

    if ! $CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT $failpoint" 2>"$err"; then
        echo "case $name: cannot arm failpoint $failpoint"
        cat "$err"
        FAILED=1
        return
    fi

    $CLICKHOUSE_CLIENT_TEST_LOGS --query_id "$query_id" -q "$query" 2>"$err" &
    local query_pid=$!

    if ! timeout 60 $CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT $failpoint PAUSE" 2>>"$err"; then
        echo "case $name: the query did not reach failpoint $failpoint"
        $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $failpoint" 2>/dev/null ||:
        wait "$query_pid" 2>/dev/null ||:
        FAILED=1
        return
    fi

    # ASYNC: a synchronous `KILL QUERY` waits for the query to leave `system.processes`, and this
    # one is parked until `SYSTEM DISABLE FAILPOINT` below.
    kill_out=$(timeout 60 $CLICKHOUSE_CLIENT --query "KILL QUERY WHERE query_id = '$query_id' ASYNC" 2>>"$err")
    if [ -z "$kill_out" ]; then
        echo "case $name: KILL QUERY matched no query"
        $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $failpoint" 2>/dev/null ||:
        wait "$query_pid" 2>/dev/null ||:
        FAILED=1
        return
    fi

    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $failpoint"
    wait "$query_pid" 2>/dev/null ||:

    if ! grep -q "QUERY_WAS_CANCELLED" "$err"; then
        echo "case $name: the query did not end with QUERY_WAS_CANCELLED"
        cat "$err"
        FAILED=1
        return
    fi

    if [ "$oracle" = "exact" ]; then
        actual=$(extract_markers "$err")
    else
        actual=$(extract_markers "$err" | LC_ALL=C sort -u)
        expected=$(printf '%s\n' "$expected" | LC_ALL=C sort -u)
    fi

    if [ "$actual" != "$expected" ]; then
        echo "case $name: unexpected cancellation markers"
        echo "expected:"
        echo "$expected"
        echo "actual:"
        echo "$actual"
        FAILED=1
        return
    fi

    rm -f "$err"
    echo "case $name: ok"
}

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS ${CLICKHOUSE_DATABASE}.distinct_lc;
    CREATE TABLE ${CLICKHOUSE_DATABASE}.distinct_lc (key LowCardinality(String)) ENGINE = Memory;
    INSERT INTO ${CLICKHOUSE_DATABASE}.distinct_lc SELECT toString(number % 1000) FROM numbers(10000);

    DROP TABLE IF EXISTS ${CLICKHOUSE_DATABASE}.distinct_null_keys;
    CREATE TABLE ${CLICKHOUSE_DATABASE}.distinct_null_keys (k Nullable(UInt64)) ENGINE = MergeTree
        PARTITION BY (CAST(if(k IS NULL, toUInt64(0), k) AS UInt64) % 2) ORDER BY tuple()
        SETTINGS $WIDE_PART;
    INSERT INTO ${CLICKHOUSE_DATABASE}.distinct_null_keys
        SELECT if(number % 9 = 0, NULL, CAST((number % 100) * 2 AS UInt64)) FROM numbers(100000);
    INSERT INTO ${CLICKHOUSE_DATABASE}.distinct_null_keys SELECT CAST(1 AS UInt64);

    DROP TABLE IF EXISTS ${CLICKHOUSE_DATABASE}.distinct_null_keys_lc;
    CREATE TABLE ${CLICKHOUSE_DATABASE}.distinct_null_keys_lc (k LowCardinality(Nullable(UInt64))) ENGINE = MergeTree
        PARTITION BY (CAST(if(k IS NULL, toUInt64(0), k) AS UInt64) % 2) ORDER BY tuple()
        SETTINGS allow_suspicious_low_cardinality_types = 1, $WIDE_PART;
    INSERT INTO ${CLICKHOUSE_DATABASE}.distinct_null_keys_lc
        SELECT if(number % 9 = 0, NULL, CAST((number % 100) * 2 AS UInt64)) FROM numbers(100000);
    INSERT INTO ${CLICKHOUSE_DATABASE}.distinct_null_keys_lc SELECT CAST(1 AS UInt64);
"

# (1) A composite fixed-width key uses `HashMethodKeysFixed`: both key packing and insertion are
# bounded by the 4096-row batch, and the unmasked hash loop observes the cancellation.
run_case "hash_rows_without_mask" "distinct_transform_pause" "exact" \
"Cancelled while hashing rows without a mask
Cancelled after filtering a chunk" \
"SELECT DISTINCT number, number % 7 FROM numbers(10000) FORMAT Null
 SETTINGS max_block_size=10000, max_threads=1, max_rows_to_read=0, enable_parallel_replicas=0,
 max_bytes_before_external_distinct=0, max_bytes_ratio_before_external_distinct=0"

# (2) Single `LowCardinality` key: the mask scan parks at its own poll site, and the early return
# right after it must prevent the masked hash loop from being entered.
run_case "lc_mask_build" "distinct_transform_lc_pause" "exact" \
"Cancelled while building the LowCardinality mask
Cancelled after filtering a chunk" \
"SELECT DISTINCT key FROM ${CLICKHOUSE_DATABASE}.distinct_lc FORMAT Null
 SETTINGS max_block_size=10000, max_threads=1, max_rows_to_read=0, enable_parallel_replicas=0,
 max_bytes_before_external_distinct=0, max_bytes_ratio_before_external_distinct=0"

# (3) Single `LowCardinality` key: the mask builds completely, then the masked hash loop parks at
# the 4096-row poll.
run_case "lc_masked_hash" "distinct_transform_pause" "exact" \
"Cancelled while hashing rows with a mask
Cancelled after filtering a chunk" \
"SELECT DISTINCT key FROM ${CLICKHOUSE_DATABASE}.distinct_lc FORMAT Null
 SETTINGS max_block_size=10000, max_threads=1, max_rows_to_read=0, enable_parallel_replicas=0,
 max_bytes_before_external_distinct=0, max_bytes_ratio_before_external_distinct=0"

# Set-fill query reads the partitioned table through two streams so the preliminary
# `DistinctTransform` is created; only one large partition is processed before the kill.
SET_FILL_SETTINGS="transform_null_in=0, max_threads=4, max_block_size=20000,\
 force_creating_set_partitions_independently=1, allow_creating_set_partitions_independently=1,\
 max_bytes_before_external_set=0, max_bytes_ratio_before_external_set=0,\
 max_rows_to_read=0, enable_parallel_replicas=0"

# (4) `Nullable` key with `skip_null_keys`: the null-map prepass observes the cancellation in its
# poll loop.
run_case "null_map_scan" "distinct_transform_null_pause" "unique" \
"Cancelled while scanning the NULL map
Cancelled after filtering a chunk" \
"SELECT count() FROM numbers(100000)
 WHERE number IN (SELECT k FROM ${CLICKHOUSE_DATABASE}.distinct_null_keys)
 FORMAT Null SETTINGS $SET_FILL_SETTINGS"

# (5) Single `LowCardinality(Nullable(...))` key with `skip_null_keys`: the LC null-marking prepass
# observes the cancellation, and the early return prevents both the LC mask scan and the
# intersection from logging another marker.
run_case "lc_null_mark" "distinct_transform_null_pause" "unique" \
"Cancelled while marking LowCardinality NULL rows
Cancelled after filtering a chunk" \
"SELECT count() FROM numbers(100000)
 WHERE number IN (SELECT k FROM ${CLICKHOUSE_DATABASE}.distinct_null_keys_lc)
 FORMAT Null SETTINGS $SET_FILL_SETTINGS"

# (6) Same single nullable LC key: the null-marking prepass completes, the LC mask scan observes
# the cancellation, and the early return prevents the mask intersection from running.
run_case "lc_mask_early_return" "distinct_transform_lc_pause" "unique" \
"Cancelled while building the LowCardinality mask
Cancelled after filtering a chunk" \
"SELECT count() FROM numbers(100000)
 WHERE number IN (SELECT k FROM ${CLICKHOUSE_DATABASE}.distinct_null_keys_lc)
 FORMAT Null SETTINGS $SET_FILL_SETTINGS"

# (7) Same single nullable LC key: both `keep` and `lc_mask` are nonempty, and the batched mask
# intersection is the site that parks and observes the cancellation before the hash loop.
run_case "lc_mask_intersection" "distinct_transform_pause" "unique" \
"Cancelled while intersecting the LowCardinality mask
Cancelled after filtering a chunk" \
"SELECT count() FROM numbers(100000)
 WHERE number IN (SELECT k FROM ${CLICKHOUSE_DATABASE}.distinct_null_keys_lc)
 FORMAT Null SETTINGS $SET_FILL_SETTINGS"

[ "$FAILED" -eq 0 ] || exit 1
