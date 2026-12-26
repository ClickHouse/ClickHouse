#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-async-insert
# Tag zookeeper: the mutation assignment of ReplicatedMergeTree keeps its state in ZooKeeper.
# Tag no-shared-merge-tree: insert_quorum is not supported by SharedMergeTree.
# Tag no-replicated-database: more replicas change the quorum and the mutation assignment.
# Tag no-async-insert: a quorum insert needs insert_quorum_parallel, which async inserts need too.

# How ReplicatedMergeTree picks the mutation version of the next MUTATE_PART entry of a part.
# Behaviour source: docs/en/operations/settings/merge-tree-settings.md, `replicated_max_mutations_in_one_entry`:
# "Max number of mutation commands that can be merged together and executed in one MUTATE_PART
# entry", and `insert_quorum` in docs/en/operations/settings/settings.md. Every entry rewrites the
# part once, so the number of superseded parts counts the entries. `max_replicated_mutations_in_queue = 0`
# holds the assignment back so several mutations queue up; the later MODIFY SETTING releases it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./04666_run_query_in_background.lib
. "$CUR_DIR"/04666_run_query_in_background.lib

# 1. A part that is still being inserted with a quorum that is not reached is not mutated, while the
#    parts of the other partitions of the same mutation are. The mutation covers both partitions, so
#    without the quorum check the quorum part would be mutated too.
$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS mv_quorum_r1 SYNC;
DROP TABLE IF EXISTS mv_quorum_r2 SYNC;
CREATE TABLE mv_quorum_r1 (p UInt8, k UInt32, v UInt32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/06361_quorum', 'r1')
PARTITION BY p ORDER BY k SETTINGS merge_selecting_sleep_ms = 100, max_merge_selecting_sleep_ms = 100;
CREATE TABLE mv_quorum_r2 (p UInt8, k UInt32, v UInt32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/06361_quorum', 'r2')
PARTITION BY p ORDER BY k SETTINGS merge_selecting_sleep_ms = 100, max_merge_selecting_sleep_ms = 100;
INSERT INTO mv_quorum_r1 VALUES (1, 1, 100);
SYSTEM SYNC REPLICA mv_quorum_r2;
SYSTEM STOP FETCHES mv_quorum_r1;"

# The first replica cannot fetch the next part, so the quorum of that part is not reached.
$CLICKHOUSE_CLIENT --insert_quorum 2 --insert_quorum_parallel 0 --insert_quorum_timeout 0 \
    -q "INSERT INTO mv_quorum_r2 VALUES (2, 2, 200)" 2>&1 |
    grep -qF 'UNKNOWN_STATUS_OF_INSERT' && echo 'quorum insert unknown'

$CLICKHOUSE_CLIENT -m -q "
SELECT 'quorum rows', count() FROM mv_quorum_r2 SETTINGS select_sequential_consistency = 1;
SELECT 'all rows', count() FROM mv_quorum_r2 SETTINGS select_sequential_consistency = 0;
ALTER TABLE mv_quorum_r2 UPDATE v = v + 1 WHERE 1 SETTINGS mutations_sync = 0;"

# The part of partition 1 is mutated, so the mutation is being assigned.
wait_for "(SELECT v FROM mv_quorum_r2 WHERE p = 1 SETTINGS select_sequential_consistency = 0) = 101"
# The quorum part is refused with the reason of the quorum check itself. Only that check writes
# this reason, so the line below cannot be reached if the part is mutated instead.
wait_for "countIf(has(mapValues(parts_postpone_reasons), 'Quorum not reached yet')) > 0
          FROM system.mutations WHERE database = currentDatabase() AND table = 'mv_quorum_r2'"
echo 'quorum postponed'

$CLICKHOUSE_CLIENT -m -q "
SELECT 'quorum', p, v FROM mv_quorum_r2 ORDER BY p SETTINGS select_sequential_consistency = 0;
SELECT 'quorum pending', count() FROM system.mutations
WHERE database = currentDatabase() AND table = 'mv_quorum_r2' AND NOT is_done;"

# 2. A barrier command (RENAME COLUMN) is never put into one entry with an earlier mutation: the
#    queued DELETE and the RENAME leave two superseded parts, one shared entry would leave one.
$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS mv_barrier SYNC;
CREATE TABLE mv_barrier (k UInt32, v UInt32, w UInt32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/06361_barrier', 'r1') ORDER BY k
SETTINGS merge_selecting_sleep_ms = 100, max_merge_selecting_sleep_ms = 100, old_parts_lifetime = 600,
         replicated_max_mutations_in_one_entry = 10000, max_replicated_mutations_in_queue = 0;
INSERT INTO mv_barrier VALUES (1, 10, 1000);
ALTER TABLE mv_barrier DELETE WHERE 0 SETTINGS mutations_sync = 0;
ALTER TABLE mv_barrier RENAME COLUMN w TO w2 SETTINGS alter_sync = 0, mutations_sync = 0;
ALTER TABLE mv_barrier MODIFY SETTING max_replicated_mutations_in_queue = 8;"
wait_for "countIf(NOT is_done) = 0 AND count() = 2 FROM system.mutations
          WHERE database = currentDatabase() AND table = 'mv_barrier'"
$CLICKHOUSE_CLIENT -m -q "
SELECT 'barrier', k, v, w2 FROM mv_barrier;
SELECT 'barrier parts', countIf(NOT active), countIf(active) FROM system.parts
WHERE database = currentDatabase() AND table = 'mv_barrier';"

# 3. Mutations around the patch part of a lightweight update are not put into one entry either,
#    because that would apply the patch out of order. All three write the same column here.
$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS mv_patch SYNC;
CREATE TABLE mv_patch (k UInt32, v UInt32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/06361_patch', 'r1') ORDER BY k
SETTINGS merge_selecting_sleep_ms = 100, max_merge_selecting_sleep_ms = 100, enable_block_number_column = 1,
         enable_block_offset_column = 1, replicated_max_mutations_in_one_entry = 10000,
         max_replicated_mutations_in_queue = 0;
INSERT INTO mv_patch VALUES (1, 10);
ALTER TABLE mv_patch UPDATE v = v * 2 WHERE 1 SETTINGS mutations_sync = 0;
UPDATE mv_patch SET v = 100 WHERE k = 1 SETTINGS enable_lightweight_update = 1;
ALTER TABLE mv_patch UPDATE v = v + 1 WHERE 1 SETTINGS mutations_sync = 0;
ALTER TABLE mv_patch MODIFY SETTING max_replicated_mutations_in_queue = 8;
ALTER TABLE mv_patch DELETE WHERE 0 SETTINGS mutations_sync = 1;
-- 10 -> 20 by the first mutation, then 100 by the patch, then 101 by the second mutation. One
-- entry for both mutations would give 201 (patch read first) or 100 (patch applied last).
SELECT 'patch', k, v FROM mv_patch;"

# 4. replicated_max_mutations_in_one_entry caps how many queued mutations one entry may carry.
$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS mv_limit SYNC;
CREATE TABLE mv_limit (k UInt32, v UInt32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/06361_limit', 'r1') ORDER BY k
SETTINGS merge_selecting_sleep_ms = 100, max_merge_selecting_sleep_ms = 100, old_parts_lifetime = 600,
         replicated_max_mutations_in_one_entry = 1, max_replicated_mutations_in_queue = 0;
INSERT INTO mv_limit VALUES (1, 10);
ALTER TABLE mv_limit UPDATE v = v + 1 WHERE 1 SETTINGS mutations_sync = 0;
ALTER TABLE mv_limit UPDATE v = v + 10 WHERE 1 SETTINGS mutations_sync = 0;
ALTER TABLE mv_limit MODIFY SETTING max_replicated_mutations_in_queue = 8;
ALTER TABLE mv_limit DELETE WHERE 0 SETTINGS mutations_sync = 1;
SELECT 'limit', k, v FROM mv_limit;
-- Every MUTATE_PART entry rewrites the part once, so with the cap of one command per entry each
-- of the three mutations leaves one superseded part behind; one entry would leave a single one.
SELECT 'limit parts', countIf(NOT active), countIf(active) FROM system.parts
WHERE database = currentDatabase() AND table = 'mv_limit';
DROP TABLE mv_limit SYNC;
DROP TABLE mv_patch SYNC;
DROP TABLE mv_barrier SYNC;
DROP TABLE mv_quorum_r2 SYNC;
DROP TABLE mv_quorum_r1 SYNC;"
