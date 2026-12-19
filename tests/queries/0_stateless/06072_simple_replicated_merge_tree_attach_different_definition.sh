#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree
# Tag no-shared-merge-tree: the test is about another table engine.

# A replica that is attached by `ATTACH TABLE` with a full definition that differs from the structure in Keeper
# must not read and write the data with its own structure: it remains in readonly mode, as with `ReplicatedMergeTree`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The server warns that `ATTACH` with a full definition is not recommended, and about the `Ordinary` database, the test is not about it.
CLIENT="$CLICKHOUSE_CLIENT --server_logs_file=/dev/null --replace_replicated_merge_tree_with_simple_replicated_merge_tree 0 --enable_simple_replicated_merge_tree 1 --force_primary_key_reverse_order 0"

ENGINE="SimpleReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t_attach_different_definition'"

# A table of an `Atomic` database that is detached can be attached back only without a definition,
# so the tables are in an `Ordinary` database.
DB="${CLICKHOUSE_DATABASE}_ordinary"

# The index granularity and the order of the key are a part of the structure in Keeper. The test runner randomizes them
# for `CREATE` (with `force_primary_key_reverse_order` and the MergeTree settings), but not for the `ATTACH` with
# the full definition, so they are fixed: otherwise the definition differs even when the columns are the same.
SETTINGS="SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi'"

$CLIENT --allow_deprecated_database_ordinary 1 -q "
    DROP DATABASE IF EXISTS $DB SYNC;
    CREATE DATABASE $DB ENGINE = Ordinary;
    CREATE TABLE $DB.r1 (k UInt64, v UInt64) ENGINE = $ENGINE, 'r1') ORDER BY k $SETTINGS;
    CREATE TABLE $DB.r2 (k UInt64, v UInt64) ENGINE = $ENGINE, 'r2') ORDER BY k $SETTINGS;
    INSERT INTO $DB.r1 VALUES (1, 10);
    SYSTEM SYNC REPLICA $DB.r2;
    DETACH TABLE $DB.r1 SYNC;
"

$CLIENT -q "ATTACH TABLE $DB.r1 (k UInt64, v UInt64, added String DEFAULT 'invented') ENGINE = $ENGINE, 'r1') ORDER BY k $SETTINGS"

echo "different definition"
$CLIENT -q "SELECT is_readonly FROM system.replicas WHERE database = '$DB' AND table = 'r1'"
$CLIENT -q "INSERT INTO $DB.r1 VALUES (2, 20, 'unreplicated')" 2>&1 | grep -m 1 -o -F 'TABLE_IS_READ_ONLY'

$CLIENT -q "DETACH TABLE $DB.r1 SYNC"
$CLIENT -q "ATTACH TABLE $DB.r1 (k UInt64, v UInt64) ENGINE = $ENGINE, 'r1') ORDER BY k $SETTINGS"

echo "same definition"
$CLIENT -q "
    SELECT is_readonly FROM system.replicas WHERE database = '$DB' AND table = 'r1';
    INSERT INTO $DB.r1 VALUES (3, 30);
    SYSTEM SYNC REPLICA $DB.r1;
    SYSTEM SYNC REPLICA $DB.r2;
    SELECT * FROM $DB.r1 ORDER BY k;
    SELECT * FROM $DB.r2 ORDER BY k;
    DROP TABLE $DB.r1 SYNC;
    DROP TABLE $DB.r2 SYNC;
    DROP DATABASE $DB SYNC;
"
