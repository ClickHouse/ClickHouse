#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


# `RESTORE` takes the data from the backup and never runs a `SELECT` written in a definition there, which reads
# with the privileges of the restoring server. Such a definition is emulated by adding `AS SELECT` to the metadata.

dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${dir:?}"
mkdir -p "${dir}"
trap 'rm -rf "${dir:?}"' EXIT
local_args=(--path="${dir}/data" -- --backups.allowed_path="${dir}/backup")

$CLICKHOUSE_LOCAL -q "
    CREATE TABLE t (x UInt64) ENGINE = Memory;
    BACKUP TABLE t TO File('${dir}/backup/') FORMAT Null;
    " "${local_args[@]}"

cp "${dir}/backup/metadata/default/t.sql" "${dir}/t.sql.orig"
for keyword in 'CREATE' 'ATTACH'; do
    $CLICKHOUSE_LOCAL --param_metadata="${dir}/backup/metadata/default/t.sql" --param_orig="${dir}/t.sql.orig" --param_keyword="$keyword" -q "
        SET engine_file_truncate_on_insert = 1;
        INSERT INTO FUNCTION file({metadata:String}, 'RawBLOB')
            SELECT replaceOne(replaceOne(raw_blob, 'CREATE TABLE', {keyword:String} || ' TABLE'), 'ENGINE = Memory', 'ENGINE = Memory AS SELECT 73 AS x')
            FROM file({orig:String}, 'RawBLOB')"
    grep -c "^$keyword TABLE .* AS SELECT 73" "${dir}/backup/metadata/default/t.sql"

    # The created table differs from the definition in the backup, which has `AS SELECT`.
    $CLICKHOUSE_LOCAL -q "
        RESTORE TABLE t AS restored_$keyword FROM File('${dir}/backup/') SETTINGS structure_only = 1 FORMAT Null; -- { serverError CANNOT_RESTORE_TABLE }
        SELECT count() FROM restored_$keyword;
        " "${local_args[@]}"
done
