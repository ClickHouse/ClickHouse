#!/usr/bin/env bash
# Tags: no-random-merge-tree-settings

# A table created before the implicit min-max indices existed may declare an index of its own that
# happens to be named `auto_minmax_index_<column>`. On load such an index, when it is identical to the
# generated one, is skipped and generated as implicitly created, so that tables written by older
# versions - which stored their implicit indices as regular ones - keep round-tripping; an index
# treated this way is reported as implicitly created and is left out of the table definition that
# gets written back on the next metadata rewrite.
#
# That must happen only for a table whose own `SETTINGS` clause states the implicit-index
# policy. The merged storage settings cannot tell: they start from the server defaults, and every
# `<merge_tree>` config override is marked as changed there, so with the policy coming from the
# config the user's own index was treated as implicit - and then lost on the next metadata rewrite.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CONFIG_FILE="${CLICKHOUSE_TMP}/05233_merge_tree_defaults.xml"

cat > "${CONFIG_FILE}" <<XML
<clickhouse>
    <merge_tree>
        <add_minmax_index_for_numeric_columns>1</add_minmax_index_for_numeric_columns>
    </merge_tree>
</clickhouse>
XML

DATA_DIR="${CLICKHOUSE_TMP:?}/05233_data"
rm -rf "${DATA_DIR}"

local_query()
{
    $CLICKHOUSE_LOCAL --config-file "${CONFIG_FILE}" --path="${DATA_DIR}" "$@"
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
-- The policy is inherited from the server config, so the index belongs to the user.
CREATE TABLE t_inherited (x UInt64, INDEX legacy_x x TYPE minmax() GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple();

-- The table states the policy itself, so it was written by a version that stored its implicit
-- indices as regular ones: the index is generated as implicit, as before.
CREATE TABLE t_stored (x UInt64, INDEX legacy_x x TYPE minmax() GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS add_minmax_index_for_numeric_columns = 1;
"
rename_stored_index t_inherited
rename_stored_index t_stored

local_query --query "
SELECT 'inherited policy, index stays explicit';
SELECT name, creation, granularity FROM system.data_skipping_indices
WHERE database = currentDatabase() AND table = 't_inherited' ORDER BY name;

SELECT 'stored policy, index becomes implicit';
SELECT name, creation, granularity FROM system.data_skipping_indices
WHERE database = currentDatabase() AND table = 't_stored' ORDER BY name;
"

rm -rf "${DATA_DIR}"
rm "${CONFIG_FILE}"
