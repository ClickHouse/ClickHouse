#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `CHECK` constraint containing a forbidden subquery is rejected on `CREATE TABLE`,
# but metadata created before that validation existed must keep loading. `RESTORE`
# creates new state from the definition in the backup, so it validates that definition
# like a `CREATE` and refuses the grandfathered constraint. Dropping the constraint from
# the original table with `ALTER TABLE ... DROP CONSTRAINT` makes a new backup restorable.
#
# To obtain a grandfathered table, create it with a valid constraint in a
# `clickhouse local` session with a persistent path, rewrite the constraint in the
# stored metadata file to a forbidden one, and start a second session (the same
# staging as in `04759_create_as_grandfathered_check_constraint_subquery.sh`).

WORK_DIR=$CLICKHOUSE_TMP/04816_restore_grandfathered
rm -rf "$WORK_DIR"

$CLICKHOUSE_LOCAL --path "$WORK_DIR" < /dev/null --query "
    CREATE TABLE aux (c1 Int) ENGINE = MergeTree ORDER BY tuple();
    INSERT INTO aux VALUES (5);
    CREATE TABLE src (c0 Int, CONSTRAINT c CHECK c0 > 0) ENGINE = MergeTree ORDER BY tuple();
    INSERT INTO src VALUES (1);
"

sed -i "s/CHECK c0 > 0/CHECK c0 + (SELECT throwIf(max(c1) = 5) FROM default.aux) > 0/" "$WORK_DIR"/store/*/*/src.sql

$CLICKHOUSE_LOCAL --path "$WORK_DIR" < /dev/null --query "
    SELECT 'load-ok', count() FROM src;

    -- RESTORE validates the definition like CREATE and refuses the constraint.
    BACKUP TABLE src TO Memory('backup_04816') FORMAT Null;
    RESTORE TABLE src AS dst FROM Memory('backup_04816') FORMAT Null; -- { serverError BAD_ARGUMENTS }
    SELECT 'restore-refused', count() FROM system.tables WHERE database = currentDatabase() AND name = 'dst';

    -- After dropping the constraint from the original, a new backup is restorable.
    ALTER TABLE src DROP CONSTRAINT c;
    BACKUP TABLE src TO Memory('backup_04816_fixed') FORMAT Null;
    RESTORE TABLE src AS dst FROM Memory('backup_04816_fixed') FORMAT Null;
    INSERT INTO dst VALUES (2);
    SELECT 'after-drop-ok', count() FROM dst;
"

rm -rf "$WORK_DIR"
