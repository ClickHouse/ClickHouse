#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table created with `CREATE TABLE ... AS file(...)` with the explicit structure is reloaded as a lazy
# `StorageTableFunctionProxy`. `DESCRIBE` with `describe_include_virtual_columns` must still list the
# virtual columns of the nested `File` storage, as it does before the reload.
WORKING_FOLDER="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${WORKING_FOLDER}"
mkdir -p "${WORKING_FOLDER}"

describe()
{
    $CLICKHOUSE_LOCAL --path "${WORKING_FOLDER}/data" -q "DESCRIBE db.t SETTINGS describe_include_virtual_columns = 1 FORMAT TSV" \
        | cut -f1 | grep -E '^(x|_path|_file|_size)$' | sort
}

$CLICKHOUSE_LOCAL --path "${WORKING_FOLDER}/data" -m -q "
    CREATE DATABASE db ENGINE = Atomic;
    CREATE TABLE db.t AS file('${WORKING_FOLDER}/data.tsv', TSV, 'x UInt64');
"
describe

# A new process loads the table from its metadata.
$CLICKHOUSE_LOCAL --path "${WORKING_FOLDER}/data" -q "SELECT engine FROM system.tables WHERE database = 'db' AND name = 't'"
describe

rm -rf "${WORKING_FOLDER}"
