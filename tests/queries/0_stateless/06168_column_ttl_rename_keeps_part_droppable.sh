#!/usr/bin/env bash

# A part whose rows have all expired stays droppable by `ttl_only_drop_parts` after RENAME COLUMN
# of a column whose TTL is 0 for every row.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

for part_type in wide compact; do
    if [ "$part_type" = "wide" ]; then min_bytes_for_wide_part=0; else min_bytes_for_wide_part=1000000000; fi
    $CLICKHOUSE_CLIENT -q "
        CREATE TABLE t_$part_type (id UInt32, ts DateTime, ct DateTime, a UInt32 TTL ct) ENGINE = MergeTree ORDER BY id TTL ts
        SETTINGS ttl_only_drop_parts = 1, merge_with_ttl_timeout = 0, max_number_of_merges_with_ttl_in_pool = 100,
            min_bytes_for_wide_part = $min_bytes_for_wide_part, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
        SYSTEM STOP TTL MERGES t_$part_type;
        INSERT INTO t_$part_type VALUES (1, now() - INTERVAL 5 DAY, toDateTime(0), 42);
        ALTER TABLE t_$part_type RENAME COLUMN a TO b SETTINGS mutations_sync = 2;
        SELECT '$part_type', part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_$part_type' AND active;
        SYSTEM START TTL MERGES t_$part_type;
        OPTIMIZE TABLE t_$part_type;
    "
    # The part may also be dropped by a background TTL merge, which OPTIMIZE does not wait for.
    for _ in $(seq 1 300); do
        rows=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM t_$part_type")
        [ "$rows" = "0" ] && break
        sleep 0.1
    done
    $CLICKHOUSE_CLIENT -q "
        SELECT '$part_type', count() FROM t_$part_type;
        DROP TABLE t_$part_type;
    "
done
