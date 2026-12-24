#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table with engine arguments and an index but without `ORDER BY` is defined with the new syntax,
# so it gets the block column settings from the server configuration and supports lightweight updates.

DATA_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${DATA_DIR}"
mkdir -p "${DATA_DIR}"

echo "<clickhouse>
    <merge_tree>
        <enable_block_number_column>1</enable_block_number_column>
        <enable_block_offset_column>1</enable_block_offset_column>
    </merge_tree>
</clickhouse>" > "${DATA_DIR}/config.xml"

$CLICKHOUSE_LOCAL --path "${DATA_DIR}/data" --config-file "${DATA_DIR}/config.xml" --enable_lightweight_update 1 --create_table_empty_primary_key_by_default 1 --query "
    CREATE TABLE t (id UInt64, v String, ver UInt64, INDEX i id TYPE minmax GRANULARITY 1) ENGINE = ReplacingMergeTree(ver);
    SELECT extractAll(engine_full, 'enable_block_\\\\w+_column = \\\\w+') FROM system.tables WHERE database = currentDatabase() AND name = 't';
    INSERT INTO t VALUES (1, 'a', 1);
    UPDATE t SET v = 'updated' WHERE id = 1;
    SELECT id, v FROM t;
"

rm -rf "${DATA_DIR}"
