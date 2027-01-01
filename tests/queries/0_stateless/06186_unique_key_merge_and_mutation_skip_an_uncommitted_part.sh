#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-ordinary-database, no-replicated-database, no-shared-merge-tree
# UNIQUE KEY: no merge or mutation takes a part whose INSERT is between its publish and its commit.
#   1. OPTIMIZE FINAL: red if it does not refuse the part.
#   2. DRY RUN naming the part: red if it does not refuse the part.
#   3. Mutation: red if it takes the part before the INSERT commits.
# no-parallel: `unique_key_insert_pause_before_commit` is server-wide.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./mergetree_mutations.lib
. "$CUR_DIR"/mergetree_mutations.lib

set -e

CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --enable_unique_key 1"

cleanup() {
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT unique_key_insert_pause_before_commit" 2>/dev/null || true
}
trap cleanup EXIT

# Runs statement `$1`, which must not wait for the INSERT, and prints the first match of `$2` in its error.
print_refusal() {
    timeout 60 $CLICKHOUSE_CLIENT --query "$1" 2>&1 | grep -o -m1 "$2" || echo "no '$2'"
}

$CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS uk_uncommitted"
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE uk_uncommitted (id UInt64, v String)
    ENGINE = MergeTree ORDER BY id UNIQUE KEY (id) SETTINGS merge_selector_algorithm = 'Manual'"
$CLICKHOUSE_CLIENT --query "INSERT INTO uk_uncommitted SELECT number, 'a' FROM numbers(3)"

# The INSERT of part all_2_2_0 stays paused until the failpoint is disabled.
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT unique_key_insert_pause_before_commit"
$CLICKHOUSE_CLIENT --async_insert 0 --query "INSERT INTO uk_uncommitted SELECT 1, 'b'" &
insert_pid=$!
$CLICKHOUSE_CLIENT --max_execution_time 120 --query "
    SYSTEM WAIT FAILPOINT unique_key_insert_pause_before_commit PAUSE"

echo "1. OPTIMIZE FINAL"
print_refusal "OPTIMIZE TABLE uk_uncommitted FINAL SETTINGS optimize_throw_if_noop = 1" \
    "Part all_2_2_0 is not visible in the latest snapshot"

echo "2. DRY RUN"
print_refusal "OPTIMIZE TABLE uk_uncommitted DRY RUN PARTS 'all_1_1_0', 'all_2_2_0'" "NO_SUCH_DATA_PART"

echo "3. Mutation"
$CLICKHOUSE_CLIENT --query "ALTER TABLE uk_uncommitted UPDATE v = concat(v, '_mutated') WHERE 1 SETTINGS mutations_sync = 0"
for _ in {1..120}; do
    state=$($CLICKHOUSE_CLIENT --query "
        SELECT if(has(parts_in_progress_names, 'all_2_2_0'), 'taken', parts_postpone_reasons['all_2_2_0'])
        FROM system.mutations WHERE database = currentDatabase() AND table = 'uk_uncommitted'")
    [ -n "$state" ] && break
    sleep 0.5
done
echo "all_2_2_0: ${state:-not considered}"

$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT unique_key_insert_pause_before_commit"
wait "$insert_pid"
wait_for_all_mutations "uk_uncommitted"
$CLICKHOUSE_CLIENT --query "
    SELECT 'parts', count(), sum(rows) FROM system.parts
    WHERE database = currentDatabase() AND table = 'uk_uncommitted' AND active"
$CLICKHOUSE_CLIENT --query "SELECT id, v FROM uk_uncommitted ORDER BY id"
$CLICKHOUSE_CLIENT --query "DROP TABLE uk_uncommitted"
