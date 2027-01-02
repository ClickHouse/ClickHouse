#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table created while `add_minmax_index_for_numeric_columns` was inherited as 0 from the config defaults may hold an
# explicit index with the reserved name of an implicit one. Such a table still attaches when the default is enabled, and
# its backup must restore as well, keeping that index.

dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${dir:?}"
mkdir -p "${dir}"
trap 'rm -rf "${dir:?}"' EXIT

$CLICKHOUSE_LOCAL -q "
    CREATE TABLE t (x UInt64, INDEX auto_minmax_index_x x TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple();
    INSERT INTO t VALUES (7);
    BACKUP TABLE t TO File('${dir}/backup/') FORMAT Null;
    " --path="${dir}/old" -- --backups.allowed_path="${dir}/backup" --merge_tree.add_minmax_index_for_numeric_columns=0

$CLICKHOUSE_LOCAL -q "
    RESTORE TABLE t FROM File('${dir}/backup/') FORMAT Null;
    SELECT x FROM t;
    SELECT x FROM t WHERE x = 7;
    SELECT name, expr, type FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't';
    SELECT value FROM system.merge_tree_settings WHERE name = 'add_minmax_index_for_numeric_columns';
    " --path="${dir}/new" -- --backups.allowed_path="${dir}/backup" --merge_tree.add_minmax_index_for_numeric_columns=1

# The same with other spellings of an equivalent declaration: the type in upper case, and another granularity.
for declaration in "x TYPE MINMAX GRANULARITY 1" "x TYPE minmax GRANULARITY 3"
do
    rm -rf "${dir:?}/old" "${dir:?}/new" "${dir:?}/backup"
    $CLICKHOUSE_LOCAL -q "
        CREATE TABLE t (x UInt64, INDEX auto_minmax_index_x ${declaration}) ENGINE = MergeTree ORDER BY tuple();
        INSERT INTO t VALUES (8);
        BACKUP TABLE t TO File('${dir}/backup/') FORMAT Null;
        " --path="${dir}/old" -- --backups.allowed_path="${dir}/backup" --merge_tree.add_minmax_index_for_numeric_columns=0

    $CLICKHOUSE_LOCAL -q "
        RESTORE TABLE t FROM File('${dir}/backup/') FORMAT Null;
        SELECT x FROM t WHERE x = 8;
        SELECT name, expr, type, granularity FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't';
        " --path="${dir}/new" -- --backups.allowed_path="${dir}/backup" --merge_tree.add_minmax_index_for_numeric_columns=1
done

# The same over columns of types that do not get an implicit index, whose explicit index is kept on `ATTACH` as well.
for column in "x Nullable(UInt64)" "x Nullable(Date)" "x LowCardinality(String)"
do
    rm -rf "${dir:?}/old" "${dir:?}/new" "${dir:?}/backup"
    $CLICKHOUSE_LOCAL -q "
        CREATE TABLE t (${column}, INDEX auto_minmax_index_x x TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple();
        INSERT INTO t VALUES (9);
        BACKUP TABLE t TO File('${dir}/backup/') FORMAT Null;
        " --path="${dir}/old" -- --backups.allowed_path="${dir}/backup" --merge_tree.add_minmax_index_for_numeric_columns=0

    $CLICKHOUSE_LOCAL -q "
        RESTORE TABLE t FROM File('${dir}/backup/') FORMAT Null;
        SELECT toTypeName(x), x FROM t WHERE x = (SELECT any(x) FROM t);
        SELECT name, expr, type FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't';
        " --path="${dir}/new" -- --backups.allowed_path="${dir}/backup" --merge_tree.add_minmax_index_for_numeric_columns=1
done
