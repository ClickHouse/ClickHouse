#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-ordinary-database, no-shared-merge-tree, no-random-detach
# Tag no-random-detach: the reattachment waits for the query paused on a fail point
# Neither ALTER MOVE PART nor a move TTL moves a part whose inserting transaction is open; the TTL moves it after COMMIT.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./transactions.lib
. "$CUR_DIR"/transactions.lib

$CLICKHOUSE_CLIENT -q "CREATE TABLE mt (k UInt32, d DateTime) ENGINE = MergeTree ORDER BY k TTL d TO DISK 'disk2_05212' SETTINGS storage_policy = 'policy_05212_a'"
tx 1 "BEGIN TRANSACTION"
tx 1 "INSERT INTO mt SETTINGS async_insert = 0 SELECT number, now() + 3 FROM numbers(10)"
$CLICKHOUSE_CLIENT -q "ALTER TABLE mt MOVE PART 'all_1_1_0' TO VOLUME 'vol2_05212'" 2>&1 | grep -o -m1 SERIALIZATION_ERROR
# The move TTL expires while the transaction is open, and the background mover gets a few tries.
sleep 6
$CLICKHOUSE_CLIENT -q "SELECT name, disk_name, creation_csn != 0 FROM system.parts WHERE database = currentDatabase() AND table = 'mt' AND active"
tx 1 "COMMIT"
for _ in {1..300}; do
    [[ $($CLICKHOUSE_CLIENT -q "SELECT disk_name FROM system.parts WHERE database = currentDatabase() AND table = 'mt' AND active") == disk2_05212 ]] && break
    sleep 0.1
done
$CLICKHOUSE_CLIENT -q "SELECT name, disk_name, creation_csn != 0 FROM system.parts WHERE database = currentDatabase() AND table = 'mt' AND active"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mt"
$CLICKHOUSE_CLIENT -q "DROP TABLE mt"
