#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-ordinary-database, no-replicated-database, no-shared-merge-tree, no-random-detach
# no-random-detach: the test pauses a transaction at the `transaction_hold_snapshot` failpoint, and a reattach before
#   a query changes which query reaches the failpoint
# UNIQUE KEY: an INSERT that writes nothing returns once the rows it lost to are visible.
#   1. ignore: every row lost to a concurrent INSERT
#   2. deduplication: the block repeats a concurrent INSERT
#   3. abort: refused for a key of a concurrent INSERT, and the error stays VIOLATED_CONSTRAINT
# Red if the SELECT after the INSERT finds 0 rows.
# The same block sent again while 3 still waits is refused too, not dropped as a duplicate, as nothing was written.
# no-parallel: `transaction_hold_snapshot` is server-wide.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

set -e

FP="transaction_hold_snapshot"
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --enable_unique_key 1 --async_insert 0 --insert_deduplicate 1"
LOG="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"

# The next commit after the release makes the earlier ones visible too.
make_visible() {
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $FP"
    $CLICKHOUSE_CLIENT --query "INSERT INTO uk_ignore SELECT 2, 2"
}

cleanup() {
    make_visible 2>/dev/null || true
    rm -f "$LOG".*
}
trap cleanup EXIT

# Runs `$2` in the background as `$1`, then returns once its server log has `$3`. `--ignore-error`: the SELECT runs after a
# refused INSERT too; an error hint would hide the server log.
start_until_logged() {
    $CLICKHOUSE_CLIENT --send_logs_level trace --ignore-error --query "$2" >"$LOG.$1.out" 2>"$LOG.$1.log" &
    for _ in {1..240}; do
        grep -qs "$3" "$LOG.$1.log" && return
        sleep 0.5
    done
    echo "$1 never logged '$3'"
    exit 1
}

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE uk_ignore (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id UNIQUE KEY (id)
    SETTINGS unique_key_conflict_action = 'ignore';
    CREATE TABLE uk_dedup (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id UNIQUE KEY (id)
    SETTINGS non_replicated_deduplication_window = 100;
    CREATE TABLE uk_abort (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id UNIQUE KEY (id)
    SETTINGS unique_key_conflict_action = 'abort', non_replicated_deduplication_window = 100"

# The first commit loads the transaction log, which must not happen under the failpoint.
$CLICKHOUSE_CLIENT --query "INSERT INTO uk_ignore SELECT 0, 0"

# Commits land, but stay invisible until `make_visible`.
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT $FP"
start_until_logged ignore_winner "INSERT INTO uk_ignore SELECT 1, 1" "committed part"
start_until_logged dedup_winner "INSERT INTO uk_dedup SETTINGS insert_deduplication_token = 't' SELECT 1, 1" "committed part"
start_until_logged abort_winner "INSERT INTO uk_abort SELECT 1, 1" "committed part"
start_until_logged ignore "INSERT INTO uk_ignore SELECT 1, 2; SELECT count() FROM uk_ignore WHERE id = 1" "staged nothing"
start_until_logged dedup "INSERT INTO uk_dedup SETTINGS insert_deduplication_token = 't' SELECT 1, 1; SELECT count() FROM uk_dedup WHERE id = 1" "staged nothing"
start_until_logged abort "INSERT INTO uk_abort SETTINGS insert_deduplication_token = 't' SELECT 1, 2; SELECT count() FROM uk_abort WHERE id = 1" "threw, rolling back"
start_until_logged abort_again "INSERT INTO uk_abort SETTINGS insert_deduplication_token = 't' SELECT 1, 2" "rolling back tid"

# Time for an INSERT that does not wait to return, and for the SELECT after it to miss the row.
sleep 2
make_visible
wait

echo "ignore $(cat "$LOG.ignore.out")"
echo "dedup $(cat "$LOG.dedup.out")"
echo "abort $(cat "$LOG.abort.out")"
echo "abort refused $(grep -c "^Code: 469.*VIOLATED_CONSTRAINT" "$LOG.abort.log")"
echo "abort again refused $(grep -c "^Code: 469.*VIOLATED_CONSTRAINT" "$LOG.abort_again.log")"

$CLICKHOUSE_CLIENT --query "DROP TABLE uk_ignore; DROP TABLE uk_dedup; DROP TABLE uk_abort"
