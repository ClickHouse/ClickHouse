#!/usr/bin/env bash

# A mutation that writes `ttl.txt` again keeps the time of the last TTL merge with `persist_ttl_merge_times`, and drops it without, as a merge does.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS t_ttl_merge_times_mutation;
    CREATE TABLE t_ttl_merge_times_mutation (key UInt64, d DateTime)
    ENGINE = MergeTree ORDER BY key
    TTL d
    SETTINGS persist_ttl_merge_times = 1, merge_with_ttl_timeout = 86400, max_number_of_merges_with_ttl_in_pool = 100;
"

# One expired and one never-expiring row (so the part is rewritten, not dropped); wait until it is merged.
function insert_and_merge()
{
    local key=$1
    $CLICKHOUSE_CLIENT -q "INSERT INTO t_ttl_merge_times_mutation VALUES ($key, now() - 1000), ($key + 1, '2100-01-01 00:00:00')"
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

# The update of the TTL column recalculates the TTL, so the mutation writes `ttl.txt` again.
function mutate_and_restart()
{
    $CLICKHOUSE_CLIENT -q "ALTER TABLE t_ttl_merge_times_mutation UPDATE d = d WHERE 1 SETTINGS mutations_sync = 2"
    $CLICKHOUSE_CLIENT -q "ALTER TABLE t_ttl_merge_times_mutation MODIFY SETTING persist_ttl_merge_times = 1"
    $CLICKHOUSE_CLIENT -q "DETACH TABLE t_ttl_merge_times_mutation"
    $CLICKHOUSE_CLIENT -q "ATTACH TABLE t_ttl_merge_times_mutation"
}

insert_and_merge 1
ttl_delete_merges 'first TTL merge'

# With the setting, the mutation keeps the time, so the partition is still postponed after a restart.
mutate_and_restart
insert_and_merge 10
ttl_delete_merges 'after mutation with the setting'

# Without the setting, the mutation drops the time, so the next TTL merge is not postponed.
$CLICKHOUSE_CLIENT -q "ALTER TABLE t_ttl_merge_times_mutation MODIFY SETTING persist_ttl_merge_times = 0"
mutate_and_restart
insert_and_merge 20
ttl_delete_merges 'after mutation without the setting'

$CLICKHOUSE_CLIENT -q "SELECT key FROM t_ttl_merge_times_mutation ORDER BY key"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_ttl_merge_times_mutation"
