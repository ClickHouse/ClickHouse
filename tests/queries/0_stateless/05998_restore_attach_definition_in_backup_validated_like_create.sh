#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


# `RESTORE` validates a definition like `CREATE`, also when the backup states it with `ATTACH`.

dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${dir:?}"
mkdir -p "${dir}"
trap 'rm -rf "${dir:?}"' EXIT
local_args=(--path="${dir}/data" -- --backups.allowed_path="${dir}/backup")

$CLICKHOUSE_LOCAL -q "
    CREATE TABLE t (x LowCardinality(UInt8)) ENGINE = MergeTree ORDER BY tuple() SETTINGS allow_suspicious_low_cardinality_types = 1;
    BACKUP TABLE t TO File('${dir}/backup/') FORMAT Null;
    RESTORE TABLE t AS restored FROM File('${dir}/backup/') FORMAT Null; -- { serverError SUSPICIOUS_TYPE_FOR_LOW_CARDINALITY }
    " "${local_args[@]}"

$CLICKHOUSE_LOCAL --param_metadata="${dir}/backup/metadata/default/t.sql" --param_copy="${dir}/t.sql" -q "
    SET engine_file_truncate_on_insert = 1;
    INSERT INTO FUNCTION file({copy:String}, 'RawBLOB')
        SELECT replaceOne(raw_blob, 'CREATE TABLE', 'ATTACH TABLE') FROM file({metadata:String}, 'RawBLOB');
    INSERT INTO FUNCTION file({metadata:String}, 'RawBLOB') SELECT * FROM file({copy:String}, 'RawBLOB')"
grep -c '^ATTACH TABLE' "${dir}/backup/metadata/default/t.sql"

$CLICKHOUSE_LOCAL -q "
    RESTORE TABLE t AS restored FROM File('${dir}/backup/') FORMAT Null; -- { serverError SUSPICIOUS_TYPE_FOR_LOW_CARDINALITY }
    SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'restored';
    SET allow_suspicious_low_cardinality_types = 1;
    RESTORE TABLE t AS restored FROM File('${dir}/backup/') FORMAT Null;
    SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'restored';
    " "${local_args[@]}"
