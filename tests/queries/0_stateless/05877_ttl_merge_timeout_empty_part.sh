#!/usr/bin/env bash

# With `persist_ttl_merge_times`, a part left empty by a TTL rewrite must keep the time of the last TTL merge in `ttl.txt`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS t_ttl_merge_timeout_empty;
    CREATE TABLE t_ttl_merge_timeout_empty (key UInt64, d DateTime)
    ENGINE = MergeTree ORDER BY key
    TTL d
    SETTINGS persist_ttl_merge_times = 1, merge_with_ttl_timeout = 86400, max_number_of_merges_with_ttl_in_pool = 100,
        remove_empty_parts = 0;
"

# One expired and one never-expiring row (so the part is rewritten, not dropped); wait until it is merged.
function insert_and_merge()
{
    local key=$1
    $CLICKHOUSE_CLIENT -q "INSERT INTO t_ttl_merge_timeout_empty VALUES ($key, now() - 1000), ($key + 1, '2100-01-01 00:00:00')"
    $CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE t_ttl_merge_timeout_empty SETTINGS optimize_throw_if_noop = 0"

    for _ in {1..600}; do
        local pending
        pending=$($CLICKHOUSE_CLIENT -q "
            SELECT (SELECT count() FROM t_ttl_merge_timeout_empty WHERE d < now())
                + (SELECT count() FROM system.merges WHERE database = currentDatabase() AND table = 't_ttl_merge_timeout_empty')")
        [ "$pending" -eq 0 ] && break
        sleep 0.1
    done
}

function ttl_delete_merges()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM FLUSH LOGS part_log;
        SELECT '$1', count() FROM system.part_log
        WHERE database = currentDatabase() AND table = 't_ttl_merge_timeout_empty'
            AND event_type = 'MergeParts' AND merge_reason = 'TTLDeleteMerge' AND error = 0;
    "
}

function restart()
{
    $CLICKHOUSE_CLIENT -q "DETACH TABLE t_ttl_merge_timeout_empty"
    $CLICKHOUSE_CLIENT -q "ATTACH TABLE t_ttl_merge_timeout_empty"
}

insert_and_merge 1
ttl_delete_merges 'first TTL merge'

# The mutation expires the remaining row, and its TTL rewrite leaves an empty part with only the time of the TTL merge.
$CLICKHOUSE_CLIENT -q "ALTER TABLE t_ttl_merge_timeout_empty UPDATE d = toDateTime('2000-01-01 00:00:00') WHERE 1 SETTINGS mutations_sync = 2"
$CLICKHOUSE_CLIENT -q "SELECT 'empty part', count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = 't_ttl_merge_timeout_empty' AND active"

# The empty part keeps the time after a restart, so the partition is still postponed and a regular merge removes the expired row.
restart
insert_and_merge 10
ttl_delete_merges 'after restart'

# The merge of the empty part carried the time over to the merged part.
restart
insert_and_merge 20
ttl_delete_merges 'after merge of empty part and restart'

$CLICKHOUSE_CLIENT -q "SELECT key FROM t_ttl_merge_timeout_empty ORDER BY key"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_ttl_merge_timeout_empty"
