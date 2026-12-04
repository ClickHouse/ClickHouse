#!/usr/bin/env bash

# The mutation that freezes the previous default of a column (see `freeze_column_defaults_on_alter`) is applied
# on the fly to the parts it has not processed yet: the existing rows keep their values right after the `ALTER`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./mergetree_mutations.lib
. "$CUR_DIR"/mergetree_mutations.lib

$CLICKHOUSE_CLIENT --query "
    DROP TABLE IF EXISTS t_frozen_pending;
    DROP TABLE IF EXISTS t_frozen_pending_drop;
    DROP TABLE IF EXISTS t_frozen_pending_type;
"

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_frozen_pending (x UInt8) ENGINE = MergeTree ORDER BY x
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

    INSERT INTO t_frozen_pending VALUES (1);
    ALTER TABLE t_frozen_pending ADD COLUMN y String DEFAULT 'Hello';

    SYSTEM STOP MERGES t_frozen_pending;
    SET alter_sync = 0;

    SELECT '-- The mutation is not executed';
    ALTER TABLE t_frozen_pending MODIFY COLUMN y DEFAULT 'World';
    INSERT INTO t_frozen_pending (x) VALUES (2);
    SELECT * FROM t_frozen_pending ORDER BY x;
    SELECT x FROM t_frozen_pending WHERE y = 'Hello' ORDER BY x;
    SELECT x FROM t_frozen_pending PREWHERE y = 'World' ORDER BY x;
    SELECT 'mutations in progress', count() FROM system.mutations
    WHERE database = currentDatabase() AND table = 't_frozen_pending' AND NOT is_done;

    SELECT '-- The default is changed again: the first frozen default wins';
    ALTER TABLE t_frozen_pending MODIFY COLUMN y DEFAULT 'Again';
    INSERT INTO t_frozen_pending (x) VALUES (3);
    SELECT * FROM t_frozen_pending ORDER BY x;

    SELECT 'mutations in progress', count() FROM system.mutations
    WHERE database = currentDatabase() AND table = 't_frozen_pending' AND NOT is_done;

    SYSTEM START MERGES t_frozen_pending;
"

wait_for_all_mutations "t_frozen_pending"

$CLICKHOUSE_CLIENT --query "
    SELECT '-- The mutations are executed';
    SELECT * FROM t_frozen_pending ORDER BY x;
    SELECT 'mutations in progress', count() FROM system.mutations
    WHERE database = currentDatabase() AND table = 't_frozen_pending' AND NOT is_done;
    SELECT 'parts', countIf(column = 'x'), 'parts that store y', countIf(column = 'y') FROM system.parts_columns
    WHERE database = currentDatabase() AND table = 't_frozen_pending' AND active AND column IN ('x', 'y');

    SELECT '-- The column is renamed';
    ALTER TABLE t_frozen_pending RENAME COLUMN y TO z;
    SELECT x, z FROM t_frozen_pending ORDER BY x;

    ALTER TABLE t_frozen_pending DETACH PARTITION tuple();
    ALTER TABLE t_frozen_pending ATTACH PARTITION tuple();
    SELECT x, z FROM t_frozen_pending ORDER BY x;

    OPTIMIZE TABLE t_frozen_pending FINAL;
    SELECT x, z FROM t_frozen_pending ORDER BY x;

    DROP TABLE t_frozen_pending;
"

$CLICKHOUSE_CLIENT --query "
    SELECT '-- The column cannot be dropped or renamed until the mutation is executed';

    CREATE TABLE t_frozen_pending_drop (x UInt8) ENGINE = MergeTree ORDER BY x
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

    INSERT INTO t_frozen_pending_drop VALUES (1);
    ALTER TABLE t_frozen_pending_drop ADD COLUMN y String DEFAULT 'Hello';

    SYSTEM STOP MERGES t_frozen_pending_drop;
    SET alter_sync = 0;

    ALTER TABLE t_frozen_pending_drop MODIFY COLUMN y DEFAULT 'World';
    SELECT * FROM t_frozen_pending_drop ORDER BY x;
    ALTER TABLE t_frozen_pending_drop DROP COLUMN y; -- { serverError BAD_ARGUMENTS }
    ALTER TABLE t_frozen_pending_drop RENAME COLUMN y TO z; -- { serverError BAD_ARGUMENTS }
    SELECT * FROM t_frozen_pending_drop ORDER BY x;

    SYSTEM START MERGES t_frozen_pending_drop;
"

wait_for_all_mutations "t_frozen_pending_drop"

$CLICKHOUSE_CLIENT --query "
    ALTER TABLE t_frozen_pending_drop DROP COLUMN y;
    ALTER TABLE t_frozen_pending_drop ADD COLUMN y String DEFAULT 'New';
    SELECT * FROM t_frozen_pending_drop ORDER BY x;
    DROP TABLE t_frozen_pending_drop;
"

$CLICKHOUSE_CLIENT --query "
    SELECT '-- The type is changed together with the default, and the column is updated';

    CREATE TABLE t_frozen_pending_type (x UInt8, v UInt8) ENGINE = MergeTree ORDER BY x
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

    INSERT INTO t_frozen_pending_type VALUES (1, 1), (2, 2);
    ALTER TABLE t_frozen_pending_type ADD COLUMN y UInt32 DEFAULT 5, ADD COLUMN z String DEFAULT 'Hello';

    SYSTEM STOP MERGES t_frozen_pending_type;
    SET alter_sync = 0, mutations_sync = 0;

    ALTER TABLE t_frozen_pending_type MODIFY COLUMN y UInt64 DEFAULT 6, MODIFY COLUMN z DEFAULT 'World';
    ALTER TABLE t_frozen_pending_type UPDATE z = 'Updated' WHERE x = 2;
    ALTER TABLE t_frozen_pending_type UPDATE v = v + 10 WHERE 1;
    INSERT INTO t_frozen_pending_type (x, v) VALUES (3, 3);
    SELECT x, y, z, toTypeName(y) FROM t_frozen_pending_type ORDER BY x SETTINGS apply_mutations_on_fly = 0;

    SYSTEM START MERGES t_frozen_pending_type;
"

wait_for_all_mutations "t_frozen_pending_type"

$CLICKHOUSE_CLIENT --query "
    SELECT * FROM t_frozen_pending_type ORDER BY x;
    DROP TABLE t_frozen_pending_type;
"
