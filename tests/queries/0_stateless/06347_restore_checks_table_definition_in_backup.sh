#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


# Before `RESTORE` creates a table it reads the definition of the table from the metadata of the backup and checks it
# (`BackupMetadataFinder::findTableInBackupImpl`): the backup must hold an entry for the table, the definition must not
# inherit its engine from another table with `AS <table>`, which `BACKUP` never writes, and it must be the definition of
# that very table, because the access check of the restore is done for the table of the backup entry. A definition that
# `BACKUP` never writes is emulated by rewriting the metadata in the backup, as in
# 06005_restore_refuses_table_definition_with_select_in_backup.sh.
# `TABLE <name> [AS <name>]` and `PARTITIONS <expr>` are the documented ways to name what is restored
# (docs/concepts/features/backup-restore/overview.mdx). Naming the same table twice is not forbidden there, so the
# restore takes it while the two definitions agree, and it restores the partitions of both entries.

dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${dir:?}"
mkdir -p "${dir}"
trap 'rm -rf "${dir:?}"' EXIT
local_args=(--path="${dir}/data" -- --backups.allowed_path="${dir}/backup")

$CLICKHOUSE_LOCAL -q "
    CREATE TABLE source (n UInt64) ENGINE = Memory;
    INSERT INTO source VALUES (7);
    CREATE TABLE source_parts (n UInt64) ENGINE = MergeTree ORDER BY n PARTITION BY n;
    INSERT INTO source_parts VALUES (1), (2), (3);
    BACKUP TABLE source, TABLE source_parts TO File('${dir}/backup/') FORMAT Null;
    " "${local_args[@]}"

cp "${dir}/backup/metadata/default/source.sql" "${dir}/source.sql.orig"

# The backup holds no entry for the table.
$CLICKHOUSE_LOCAL -q "
    RESTORE TABLE absent AS restored_table FROM File('${dir}/backup/') FORMAT Null; -- { serverError BACKUP_ENTRY_NOT_FOUND }
    SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'restored_table';
    " "${local_args[@]}"

# The entry holds a definition that inherits the engine of another table, and one that is of a table of another
# database. Both are refused, and no table is created.
for definition in "CREATE TABLE default.source AS default.other" "CREATE TABLE otherdb.source (n UInt64) ENGINE = Memory"; do
    printf '%s' "$definition" > "${dir}/backup/metadata/default/source.sql"
    $CLICKHOUSE_LOCAL -q "
        RESTORE TABLE source AS restored_table FROM File('${dir}/backup/') SETTINGS structure_only = 1 FORMAT Null; -- { serverError CANNOT_RESTORE_TABLE }
        SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'restored_table';
        " "${local_args[@]}"
done

cp "${dir}/source.sql.orig" "${dir}/backup/metadata/default/source.sql"

# The same table is named twice under the same new name. Its two definitions are equal, so the restore runs and the
# table holds its row; of the partitions 1, 2, 3 the two entries ask for 1 and 2, and both are restored.
$CLICKHOUSE_LOCAL -q "
    RESTORE TABLE source AS restored_table, TABLE source AS restored_table FROM File('${dir}/backup/') FORMAT Null;
    SELECT n FROM restored_table;
    RESTORE TABLE source_parts AS restored_parts PARTITIONS 1, TABLE source_parts AS restored_parts PARTITIONS 2 FROM File('${dir}/backup/') FORMAT Null;
    SELECT count(), sum(n) FROM restored_parts;
    " "${local_args[@]}"
