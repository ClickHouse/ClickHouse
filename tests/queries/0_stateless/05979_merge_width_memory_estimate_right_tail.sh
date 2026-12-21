#!/usr/bin/env bash

# When `merge_memory_estimate_per_source_part_column` caps merges at or below `min_parts_to_merge_at_once`, the
# minimum is lowered to the cap. The heuristic that removes small parts at the right of a range must then not
# trim a range below the minimum, otherwise every candidate below is rejected and merges stall. Both a minimum
# above the cap (4) and a minimum equal to the cap (3) are checked.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

memory_limit=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.server_settings WHERE name = 'max_server_memory_usage'")

# The cap is `memory_limit / 16 / columns / estimate`, and the table has two columns. Aim at the middle of the
# interval of estimates for a cap of three parts, so that a small change of the limit at runtime keeps the cap.
estimate=$(( memory_limit / (32 * 3 + 16) ))

function check()
{
    local min_parts=$1

    echo "min_parts_to_merge_at_once = $min_parts"

    $CLICKHOUSE_CLIENT -q "
        CREATE TABLE t_tail (k UInt64, payload String CODEC(NONE)) ENGINE = MergeTree ORDER BY k
        SETTINGS merge_selector_algorithm = 'Simple', merge_selector_base = 2, min_parts_to_merge_at_once = $min_parts,
            merge_memory_estimate_per_source_part_column = $estimate,
            merge_selector_enable_heuristic_to_lower_max_parts_to_merge_at_once = 0;
        SYSTEM STOP MERGES t_tail;
        INSERT INTO t_tail SELECT 0, repeat('x', 65536);
        INSERT INTO t_tail SELECT 1, repeat('x', 65536);
        INSERT INTO t_tail VALUES (2, 'x');
        INSERT INTO t_tail SELECT number + 3, repeat('x', 524288) FROM numbers(16) SETTINGS max_threads = 1;
    "

    # The three small parts are merged in front of the large one: the tiny third part must not be trimmed away.
    $CLICKHOUSE_CLIENT -q "SYSTEM START MERGES t_tail"

    for _ in $(seq 1 600); do
        parts=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't_tail' AND active")
        if (( parts <= 2 )); then
            break
        fi
        sleep 0.1
    done

    $CLICKHOUSE_CLIENT -q "
        SYSTEM STOP MERGES t_tail;
        SELECT 'active parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't_tail' AND active;
        SYSTEM FLUSH LOGS part_log;
        SELECT 'within cap', count() > 0, max(length(merged_from)) <= 3
            FROM system.part_log WHERE database = currentDatabase() AND table = 't_tail' AND event_type = 'MergeParts';
        SELECT count() FROM t_tail;
        DROP TABLE t_tail;
    "
}

check 4
check 3
