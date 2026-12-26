#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-ordinary-database
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database, no-ordinary-database: the query specifies the UUID of the table.

# The engine is experimental. `ATTACH TABLE` with a full definition creates a table from a definition that the user gives,
# as `CREATE` does, so it needs the `enable_simple_replicated_merge_tree` setting,
# unlike `ATTACH TABLE` without a definition, which takes the stored definition of a table that already exists.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The server warns that `ATTACH` with a full definition is not recommended, the test is not about it.
# The settings can be enabled in the profile if the tests of `ReplicatedMergeTree` are run with this engine.
CLIENT="$CLICKHOUSE_CLIENT --server_logs_file=/dev/null --replace_replicated_merge_tree_with_simple_replicated_merge_tree 0"

UUID=$($CLIENT -q "SELECT generateUUIDv4()")
QUERY="ATTACH TABLE t UUID '$UUID' (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key"

$CLIENT -q "DROP TABLE IF EXISTS t SYNC"

$CLIENT --enable_simple_replicated_merge_tree 0 -q "$QUERY" 2>&1 | grep -m 1 -o -F 'SUPPORT_IS_DISABLED'
$CLIENT -q "SELECT 'tables without the setting', count() FROM system.tables WHERE database = currentDatabase() AND name = 't'"

# The setting that replaces the engines of the `Replicated*MergeTree` tables allows the experimental engines
# only for the tables whose engine it has replaced, and this query names the engine itself.
$CLICKHOUSE_CLIENT --server_logs_file=/dev/null --enable_simple_replicated_merge_tree 0 --replace_replicated_merge_tree_with_simple_replicated_merge_tree 1 \
    -q "$QUERY" 2>&1 | grep -m 1 -o -F 'SUPPORT_IS_DISABLED'
$CLIENT -q "SELECT 'tables with the replacement of the engines only', count() FROM system.tables WHERE database = currentDatabase() AND name = 't'"

$CLIENT --enable_simple_replicated_merge_tree 1 -q "$QUERY"
# The usual tests of `ReplicatedMergeTree` can be run with this engine, and `SimpleReplicated` is replaced with `Replicated` in their output,
# so the test does not print the name of the engine as is.
$CLIENT -q "SELECT 'tables with the setting', count(), any(engine LIKE 'Simple%') FROM system.tables WHERE database = currentDatabase() AND name = 't'"

# The table that already exists is attached without the setting.
$CLIENT --enable_simple_replicated_merge_tree 0 -q "
    DETACH TABLE t;
    ATTACH TABLE t;
    SELECT 'tables that are attached again', count() FROM system.tables WHERE database = currentDatabase() AND name = 't';
    DROP TABLE t SYNC;
"
