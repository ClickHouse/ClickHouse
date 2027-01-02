#!/usr/bin/env bash
# Tags: no-random-merge-tree-settings

# A table created before the implicit min-max indices were enabled by default may declare an index of
# its own that happens to be named `auto_minmax_index_<column>`. On load such an index, when it is
# identical to the generated one, is treated as implicitly created only when the table's stored
# `SETTINGS` clause enables the implicit-index policy of the indexed column's own category. A stored
# policy of another category says nothing about the origin of the index: treating it as implicit then
# made it disappear from the definition on the next metadata rewrite, and from the table once the
# numeric policy was turned off.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="${CLICKHOUSE_TMP:?}/05406_data"
rm -rf "${DATA_DIR}"

local_query()
{
    $CLICKHOUSE_LOCAL --path="${DATA_DIR}" "$@"
}

# A new definition cannot use the reserved name, so a table stored by an older version is emulated: the
# index is created under another name, and its stored definition is rewritten before the next start.
rename_stored_index()
{
    $CLICKHOUSE_LOCAL --param_metadata="${DATA_DIR}/metadata/default/$1.sql" --param_copy="${DATA_DIR}/$1.sql.copy" -q "
        SET engine_file_truncate_on_insert = 1;
        INSERT INTO FUNCTION file({copy:String}, 'RawBLOB')
            SELECT replaceOne(raw_blob, 'INDEX legacy_x ', 'INDEX auto_minmax_index_x ') FROM file({metadata:String}, 'RawBLOB');
        INSERT INTO FUNCTION file({metadata:String}, 'RawBLOB') SELECT * FROM file({copy:String}, 'RawBLOB')"
}

local_query --query "
CREATE TABLE t_string_disabled (x UInt64, INDEX legacy_x x TYPE minmax() GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS add_minmax_index_for_numeric_columns = 1, add_minmax_index_for_string_columns = 0;

CREATE TABLE t_other_category (x UInt64, INDEX legacy_x x TYPE minmax() GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS add_minmax_index_for_string_columns = 0;

CREATE TABLE t_other_category_enabled (x UInt64, INDEX legacy_x x TYPE minmax() GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS add_minmax_index_for_string_columns = 1;

CREATE TABLE t_numeric_stored (x UInt64, INDEX legacy_x x TYPE minmax() GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS add_minmax_index_for_numeric_columns = 1;
"
for table in t_string_disabled t_other_category t_other_category_enabled t_numeric_stored
do
    rename_stored_index "$table"
done

local_query --query "
SELECT table, name, creation, granularity FROM system.data_skipping_indices
WHERE database = currentDatabase() AND table LIKE 't\\_%' ORDER BY table, name;
"

rm -rf "${DATA_DIR}"
