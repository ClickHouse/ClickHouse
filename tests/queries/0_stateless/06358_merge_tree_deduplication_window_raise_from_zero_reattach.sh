#!/usr/bin/env bash
# Tags: no-async-insert
# no-async-insert: async inserts compute deduplication block ids differently

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Block ids inserted before the table was loaded with a zero deduplication window must not come back
# after `non_replicated_deduplication_window` is raised and the table is reattached.
# The table inherits the window from the merge_tree section of the configuration: 6 in the first run, 0 in the second.

path="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$path"

$CLICKHOUSE_LOCAL --path "$path" --query "
    CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t VALUES (42);
    INSERT INTO t VALUES (42); -- deduplicated
    SELECT count() FROM t;
" -- --merge_tree.non_replicated_deduplication_window=6

$CLICKHOUSE_LOCAL --path "$path" --query "
    ALTER TABLE t MODIFY SETTING non_replicated_deduplication_window = 6;
    DETACH TABLE t;
    ATTACH TABLE t;
    INSERT INTO t VALUES (42); -- not deduplicated
    INSERT INTO t VALUES (42); -- deduplicated
    SELECT count() FROM t;
" -- --merge_tree.non_replicated_deduplication_window=0

rm -rf "$path"
