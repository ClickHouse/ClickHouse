#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, no-replicated-database, no-shared-merge-tree, no-random-detach
# no-parallel: uses a global failpoint and two replicas with stopped replication queues.
# no-fasttest: a test that arms a global failpoint must run alone, and such tests are kept out of the fast test.
# no-replicated-database: the test controls replication queues of individual tables.
# no-shared-merge-tree: the failpoint is in the `ReplicatedMergeTree` block allocation path.
# no-random-detach: reattaching a table while the update holds it waits for the update, which waits for the stopped
# replication queue; a reattachment also starts the replication queues that the test keeps stopped.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

function cleanup_tables()
{
	$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT rmt_lightweight_update_sleep_after_block_allocation" 2>/dev/null || true
	$CLICKHOUSE_CLIENT --query "SYSTEM START REPLICATION QUEUES $R1" 2>/dev/null || true
	$CLICKHOUSE_CLIENT --query "SYSTEM START REPLICATION QUEUES $R2" 2>/dev/null || true
	wait || true
	$CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS $R2 SYNC" 2>/dev/null || true
	$CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS $R1 SYNC" 2>/dev/null || true
}

function cleanup()
{
	cleanup_tables
}
trap cleanup EXIT

# Runs a lightweight update of partition 2 whose rows arrive from the other replica while the update
# waits for committing inserts, and checks that the update has patched all of them.
function run_case()
{
	local name=$1
	local assignment=$2
	R1=t_lwu_prune_empty_03100_58_${name}_r1
	R2=t_lwu_prune_empty_03100_58_${name}_r2

	$CLICKHOUSE_CLIENT --query "
		SET insert_keeper_fault_injection_probability = 0.0;

		DROP TABLE IF EXISTS $R2 SYNC;
		DROP TABLE IF EXISTS $R1 SYNC;

		CREATE TABLE $R1 (p UInt8, x UInt64, v UInt64)
		ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t_lwu_prune_empty_03100_58_$name', 'r1')
		PARTITION BY p ORDER BY x
		SETTINGS
			enable_block_number_column = 1,
			enable_block_offset_column = 1,
			remove_empty_parts = 0;

		CREATE TABLE $R2 (p UInt8, x UInt64, v UInt64)
		ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t_lwu_prune_empty_03100_58_$name', 'r2')
		PARTITION BY p ORDER BY x
		SETTINGS
			enable_block_number_column = 1,
			enable_block_offset_column = 1,
			remove_empty_parts = 0;

		INSERT INTO $R1 SELECT 1, number, 1 FROM numbers(50);
		INSERT INTO $R1 SELECT 2, number, 1 FROM numbers(50);
		SYSTEM SYNC REPLICA $R2;

		ALTER TABLE $R1 DELETE WHERE p = 2 SETTINGS mutations_sync = 2;

		SYSTEM STOP REPLICATION QUEUES $R1;

		SELECT count() FROM system.parts
		WHERE database = currentDatabase() AND table = '$R1' AND partition_id = '2' AND active AND rows = 0;
	"

	$CLICKHOUSE_CLIENT --query "INSERT INTO $R2 SELECT 2, 1000000 + number, 1 FROM numbers(30)"

	block_numbers_path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t_lwu_prune_empty_03100_58_$name/block_numbers/2"
	block_count_before=$($CLICKHOUSE_CLIENT --query "
		SYSTEM FLUSH LOGS zookeeper_log;
		SELECT count() FROM system.zookeeper_log
		WHERE event_date >= yesterday() AND event_time >= now() - 600
		  AND type = 'Response' AND op_num = 'Create' AND path = '$block_numbers_path/block-'
		  AND startsWith(path_created, '$block_numbers_path/block-')")

	$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT rmt_lightweight_update_sleep_after_block_allocation"

	$CLICKHOUSE_CLIENT --query "UPDATE $R1 SET v = $assignment WHERE p = 2 SETTINGS enable_lightweight_update = 1, enable_shared_storage_snapshot_in_query = 1" &

	for _ in {0..300}; do
		sleep 0.3
		block_count_after=$($CLICKHOUSE_CLIENT --query "
			SYSTEM FLUSH LOGS zookeeper_log;
			SELECT count() FROM system.zookeeper_log
			WHERE event_date >= yesterday() AND event_time >= now() - 600
			  AND type = 'Response' AND op_num = 'Create' AND path = '$block_numbers_path/block-'
			  AND startsWith(path_created, '$block_numbers_path/block-')")
		if [[ "$block_count_after" -gt "$block_count_before" ]]; then
			break
		fi
	done

	if [[ "$block_count_after" -le "$block_count_before" ]]; then
		echo "Failed to observe a new block allocation for lightweight update at $block_numbers_path" >&2
		exit 2
	fi

	$CLICKHOUSE_CLIENT --query "SYSTEM START REPLICATION QUEUES $R1"

	wait


	result=$($CLICKHOUSE_CLIENT --query "
		SYSTEM SYNC REPLICA $R1;
		SYSTEM SYNC REPLICA $R2;

		SELECT count() FROM $R1 WHERE p = 2 AND v = 1 SETTINGS apply_patch_parts = 1;
		SELECT count() FROM $R2 WHERE p = 2 AND v = 1 SETTINGS apply_patch_parts = 1")

	if [[ "$result" != $'0\n0' ]]; then
		echo "Unexpected unpatched-row counts in case $name:" >&2
		echo "$result" >&2
		$CLICKHOUSE_CLIENT --query "
			SELECT 'patch parts', name, rows FROM system.parts
			WHERE database = currentDatabase() AND table IN ('$R1', '$R2') AND startsWith(name, 'patch')
			ORDER BY table, name;
			SELECT 'partition 2 parts', table, name, rows, min_block_number, max_block_number FROM system.parts
			WHERE database = currentDatabase() AND table IN ('$R1', '$R2') AND partition_id = '2'
			ORDER BY table, name;
			SELECT 'frozen mutation version', table, mutation_id, block_numbers.partition_id, block_numbers.number
			FROM system.mutations
			WHERE database = currentDatabase() AND table = '$R1'
			ORDER BY create_time DESC;" >&2
		exit 1
	fi

	echo "$result"

	cleanup_tables
}

run_case plain 999
# The `IN` operand names the updated table, so validating it in `InterpreterUpdateQuery` takes a storage
# snapshot of the table before the update waits for committing inserts.
run_case in_assignment "if((p, x, v) IN t_lwu_prune_empty_03100_58_in_assignment_r1, 999, 998)"
