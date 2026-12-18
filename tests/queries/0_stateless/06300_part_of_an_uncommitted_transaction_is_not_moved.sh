#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-ordinary-database, no-shared-merge-tree
# ALTER MOVE PART refuses a part whose inserting transaction is open, and moves it after COMMIT.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./transactions.lib
. "$CUR_DIR"/transactions.lib

$CLICKHOUSE_CLIENT -q "CREATE TABLE mt (k UInt32) ENGINE = MergeTree ORDER BY k SETTINGS storage_policy = 'policy_05212_a'"
tx 1 "BEGIN TRANSACTION"
tx 1 "INSERT INTO mt SELECT number FROM numbers(10)"
$CLICKHOUSE_CLIENT -q "ALTER TABLE mt MOVE PART 'all_1_1_0' TO VOLUME 'vol2_05212'" 2>&1 | grep -o -m1 SERIALIZATION_ERROR
tx 1 "COMMIT"
$CLICKHOUSE_CLIENT -q "ALTER TABLE mt MOVE PART 'all_1_1_0' TO DISK 'disk2_05212'"
$CLICKHOUSE_CLIENT -q "SELECT name, disk_name, creation_csn != 0 FROM system.parts WHERE database = currentDatabase() AND table = 'mt' AND active"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mt"
$CLICKHOUSE_CLIENT -q "DROP TABLE mt"
