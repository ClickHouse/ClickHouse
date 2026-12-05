#!/usr/bin/env bash
# Tags: replica

# The previous default of a column is frozen on a change of the default expression (see
# `freeze_column_defaults_on_alter`) in `ReplicatedMergeTree`, where the mutation of an `ALTER` applies to the parts
# by their metadata version.
# The queries to `system.mutations` look only at the mutations that freeze a default, because the other entries that
# the table lists there for an `ALTER` depend on the engine.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./mergetree_mutations.lib
. "$CUR_DIR"/mergetree_mutations.lib

$CLICKHOUSE_CLIENT --query "
    DROP TABLE IF EXISTS t_frozen_r1 SYNC;
    DROP TABLE IF EXISTS t_frozen_r2 SYNC;
    DROP TABLE IF EXISTS t_frozen_r3 SYNC;
    DROP TABLE IF EXISTS t_frozen_p1 SYNC;
    DROP TABLE IF EXISTS t_frozen_p2 SYNC;
"

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_frozen_r1 (x UInt8) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_frozen_r', 'r1') ORDER BY x
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, merge_selecting_sleep_ms = 100, max_merge_selecting_sleep_ms = 200;
    CREATE TABLE t_frozen_r2 (x UInt8) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_frozen_r', 'r2') ORDER BY x
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, merge_selecting_sleep_ms = 100, max_merge_selecting_sleep_ms = 200;

    SET alter_sync = 2;

    INSERT INTO t_frozen_r1 VALUES (1);
    ALTER TABLE t_frozen_r1 ADD COLUMN y String DEFAULT 'Hello';
    ALTER TABLE t_frozen_r1 MODIFY COLUMN y DEFAULT 'World';
    INSERT INTO t_frozen_r2 (x) VALUES (2);
    ALTER TABLE t_frozen_r2 MODIFY COLUMN y DEFAULT 'Again';
    INSERT INTO t_frozen_r1 (x) VALUES (3);

    SYSTEM SYNC REPLICA t_frozen_r1;
    SYSTEM SYNC REPLICA t_frozen_r2;

    SELECT 'r1', * FROM t_frozen_r1 ORDER BY x;
    SELECT 'r2', * FROM t_frozen_r2 ORDER BY x;

    SELECT 'mutation', command, is_done FROM system.mutations
    WHERE database = currentDatabase() AND table = 't_frozen_r1' AND command LIKE '%FREEZE COLUMN DEFAULT%' ORDER BY mutation_id;

    SELECT '-- A new replica fetches the parts with the frozen default';
    CREATE TABLE t_frozen_r3 (x UInt8, y String DEFAULT 'Again')
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_frozen_r', 'r3') ORDER BY x
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, merge_selecting_sleep_ms = 100, max_merge_selecting_sleep_ms = 200;
    SYSTEM SYNC REPLICA t_frozen_r3;
    SELECT 'r3', * FROM t_frozen_r3 ORDER BY x;

    SELECT '-- A merge writes the frozen values';
    OPTIMIZE TABLE t_frozen_r1 FINAL;
    SYSTEM SYNC REPLICA t_frozen_r2;
    SYSTEM SYNC REPLICA t_frozen_r3;
    ALTER TABLE t_frozen_r1 MODIFY COLUMN y DEFAULT 'After merge';
    SELECT 'r1', * FROM t_frozen_r1 ORDER BY x;
    SELECT 'r2', * FROM t_frozen_r2 ORDER BY x;
    SELECT 'r3', * FROM t_frozen_r3 ORDER BY x;

    DROP TABLE t_frozen_r1 SYNC;
    DROP TABLE t_frozen_r2 SYNC;
    DROP TABLE t_frozen_r3 SYNC;
"

# With `max_replicated_mutations_in_queue = 0`, mutations are not assigned while merges are.
$CLICKHOUSE_CLIENT --query "
    SELECT '-- The mutation is not executed';

    CREATE TABLE t_frozen_p1 (p UInt8, x UInt8)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_frozen_p', 'r1') PARTITION BY p ORDER BY x
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, max_replicated_mutations_in_queue = 0,
        merge_selecting_sleep_ms = 100, max_merge_selecting_sleep_ms = 200;
    CREATE TABLE t_frozen_p2 (p UInt8, x UInt8)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_frozen_p', 'r2') PARTITION BY p ORDER BY x
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, max_replicated_mutations_in_queue = 0,
        merge_selecting_sleep_ms = 100, max_merge_selecting_sleep_ms = 200;

    INSERT INTO t_frozen_p1 VALUES (0, 1);
    INSERT INTO t_frozen_p1 VALUES (0, 2);
    INSERT INTO t_frozen_p1 VALUES (1, 3);
    ALTER TABLE t_frozen_p1 ADD COLUMN y String DEFAULT 'Hello' SETTINGS alter_sync = 2;

    ALTER TABLE t_frozen_p1 MODIFY COLUMN y DEFAULT 'World' SETTINGS alter_sync = 0;
    SYSTEM SYNC REPLICA t_frozen_p1;
    SYSTEM SYNC REPLICA t_frozen_p2;

    SELECT 'r1', * FROM t_frozen_p1 ORDER BY x;
    SELECT 'r2', * FROM t_frozen_p2 ORDER BY x;
    SELECT 'mutations in progress', count() FROM system.mutations
    WHERE database = currentDatabase() AND table = 't_frozen_p1' AND command LIKE '%FREEZE COLUMN DEFAULT%' AND NOT is_done;

    SELECT '-- A merge of the parts the mutation has not processed writes the frozen values';
    OPTIMIZE TABLE t_frozen_p1 PARTITION 0 FINAL;
    SYSTEM SYNC REPLICA t_frozen_p2;
    INSERT INTO t_frozen_p2 (p, x) VALUES (0, 4), (1, 5);
    SYSTEM SYNC REPLICA t_frozen_p1;

    SELECT 'r1', * FROM t_frozen_p1 ORDER BY x;
    SELECT 'r2', * FROM t_frozen_p2 ORDER BY x;
    SELECT 'mutations in progress', count() FROM system.mutations
    WHERE database = currentDatabase() AND table = 't_frozen_p1' AND command LIKE '%FREEZE COLUMN DEFAULT%' AND NOT is_done;
    SELECT partition, 'parts', countIf(column = 'x'), 'parts that store y', countIf(column = 'y') FROM system.parts_columns
    WHERE database = currentDatabase() AND table = 't_frozen_p1' AND active AND column IN ('x', 'y')
    GROUP BY partition ORDER BY partition;

    ALTER TABLE t_frozen_p1 MODIFY SETTING max_replicated_mutations_in_queue = 8;
    ALTER TABLE t_frozen_p2 MODIFY SETTING max_replicated_mutations_in_queue = 8;
"

wait_for_all_mutations "t_frozen_p1"
wait_for_all_mutations "t_frozen_p2"

$CLICKHOUSE_CLIENT --query "
    SELECT '-- The mutation is executed';
    SELECT 'r1', * FROM t_frozen_p1 ORDER BY x;
    SELECT 'r2', * FROM t_frozen_p2 ORDER BY x;
    SELECT partition, 'parts', countIf(column = 'x'), 'parts that store y', countIf(column = 'y') FROM system.parts_columns
    WHERE database = currentDatabase() AND table = 't_frozen_p1' AND active AND column IN ('x', 'y')
    GROUP BY partition ORDER BY partition;

    ALTER TABLE t_frozen_p1 MODIFY COLUMN y DEFAULT 'Again' SETTINGS alter_sync = 2;
    INSERT INTO t_frozen_p1 (p, x) VALUES (1, 6);
    SYSTEM SYNC REPLICA t_frozen_p2;
    SELECT 'r1', * FROM t_frozen_p1 ORDER BY x;
    SELECT 'r2', * FROM t_frozen_p2 ORDER BY x;

    DROP TABLE t_frozen_p1 SYNC;
    DROP TABLE t_frozen_p2 SYNC;
"
