#!/usr/bin/env bash

# Without `persist_ttl_merge_times`, a mutation that writes `ttl.txt` again drops the time of the last TTL merge, as a merge does.
# A mutation that hardlinks `ttl.txt` keeps it, in memory and on disk. With the setting, a mutation always keeps it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Wide parts in full storage, so that an update of `v` hardlinks `ttl.txt`.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS t_ttl_merge_times_mutation;
    CREATE TABLE t_ttl_merge_times_mutation (key UInt64, d DateTime, v UInt64)
    ENGINE = MergeTree ORDER BY key
    TTL d
    SETTINGS persist_ttl_merge_times = 1, merge_with_ttl_timeout = 86400, max_number_of_merges_with_ttl_in_pool = 100,
        min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
"

# One expired and one never-expiring row (so the part is rewritten, not dropped); wait until it is merged.
function insert_and_merge()
{
    local key=$1
    $CLICKHOUSE_CLIENT -q "INSERT INTO t_ttl_merge_times_mutation VALUES ($key, now() - 1000, 0), ($key + 1, '2100-01-01 00:00:00', 0)"
    $CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE t_ttl_merge_times_mutation SETTINGS optimize_throw_if_noop = 0"

    for _ in {1..600}; do
        local pending
        pending=$($CLICKHOUSE_CLIENT -q "
            SELECT (SELECT count() FROM t_ttl_merge_times_mutation WHERE d < now())
                + (SELECT count() FROM system.merges WHERE database = currentDatabase() AND table = 't_ttl_merge_times_mutation')")
        [ "$pending" -eq 0 ] && break
        sleep 0.1
    done
}

function ttl_delete_merges()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM FLUSH LOGS part_log;
        SELECT '$1', count() FROM system.part_log
        WHERE database = currentDatabase() AND table = 't_ttl_merge_times_mutation'
            AND event_type = 'MergeParts' AND merge_reason = 'TTLDeleteMerge' AND error = 0;
    "
}

# Run the mutation with the given value of the setting, then turn the setting on.
function mutate()
{
    local persist=$1 assignment=$2
    $CLICKHOUSE_CLIENT -q "ALTER TABLE t_ttl_merge_times_mutation MODIFY SETTING persist_ttl_merge_times = $persist"
    $CLICKHOUSE_CLIENT -q "ALTER TABLE t_ttl_merge_times_mutation UPDATE $assignment WHERE 1 SETTINGS mutations_sync = 2"
    $CLICKHOUSE_CLIENT -q "ALTER TABLE t_ttl_merge_times_mutation MODIFY SETTING persist_ttl_merge_times = 1"
}

# The restart also clears the times of the TTL merges kept in memory by the merge selection.
function restart()
{
    $CLICKHOUSE_CLIENT -q "DETACH TABLE t_ttl_merge_times_mutation"
    $CLICKHOUSE_CLIENT -q "ATTACH TABLE t_ttl_merge_times_mutation"
}

insert_and_merge 1
ttl_delete_merges 'first TTL merge'

# With the setting, the update of the TTL column writes `ttl.txt` again and keeps the time, so the partition stays postponed.
mutate 1 'd = d'
restart
insert_and_merge 10
ttl_delete_merges 'rewritten ttl.txt with the setting'

# Without the setting, the update of `v` hardlinks `ttl.txt`, so the part keeps the time in memory and on disk.
restart
mutate 0 'v = v + 1'
insert_and_merge 20
ttl_delete_merges 'hardlinked ttl.txt without the setting, before restart'

mutate 0 'v = v + 1'
restart
insert_and_merge 30
ttl_delete_merges 'hardlinked ttl.txt without the setting, after restart'

# Without the setting, the update of the TTL column writes `ttl.txt` again without the time, so the next TTL merge is not postponed.
mutate 0 'd = d'
restart
insert_and_merge 40
ttl_delete_merges 'rewritten ttl.txt without the setting'

# Without the setting, a RENAME COLUMN that moves the column TTL information to the new name writes `ttl.txt` again without the time.
$CLICKHOUSE_CLIENT -q "ALTER TABLE t_ttl_merge_times_mutation ADD COLUMN c UInt64 MATERIALIZED 0 TTL d + INTERVAL 1 YEAR"
$CLICKHOUSE_CLIENT -q "ALTER TABLE t_ttl_merge_times_mutation MATERIALIZE TTL SETTINGS mutations_sync = 2"
$CLICKHOUSE_CLIENT -q "ALTER TABLE t_ttl_merge_times_mutation MODIFY SETTING persist_ttl_merge_times = 0"
$CLICKHOUSE_CLIENT -q "ALTER TABLE t_ttl_merge_times_mutation RENAME COLUMN c TO c_renamed SETTINGS mutations_sync = 2"
$CLICKHOUSE_CLIENT -q "ALTER TABLE t_ttl_merge_times_mutation MODIFY SETTING persist_ttl_merge_times = 1"
restart
insert_and_merge 50
ttl_delete_merges 'ttl.txt rewritten by RENAME COLUMN without the setting'

$CLICKHOUSE_CLIENT -q "SELECT key FROM t_ttl_merge_times_mutation ORDER BY key"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_ttl_merge_times_mutation"
