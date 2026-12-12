#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A skip index over an ALIAS column that expands to IN <table> is rejected for a new definition,
# but a definition stored before that check existed must still load. Such a definition works with
# a Set table on the right-hand side, which is a ready set. The table is stored in a clickhouse-local
# data directory, its stored definition is rewritten to carry such an index, and the next start loads it.

data="${CLICKHOUSE_TMP:?}/05460_data"
rm -rf "$data" "$data.sql"

$CLICKHOUSE_LOCAL --path="$data" -q "
    CREATE TABLE t_index_attach_keys (p UInt8) ENGINE = Set;
    INSERT INTO t_index_attach_keys VALUES (1);
    CREATE TABLE t_index_attach (p UInt8, flag UInt8 ALIAS p IN t_index_attach_keys, INDEX i p TYPE minmax GRANULARITY 1)
    ENGINE = MergeTree ORDER BY p;"

$CLICKHOUSE_LOCAL --param_metadata="$data/metadata/default/t_index_attach.sql" --param_copy="$data.sql" -q "
    SET engine_file_truncate_on_insert = 1;
    INSERT INTO FUNCTION file({copy:String}, 'RawBLOB')
        SELECT replaceOne(raw_blob, 'INDEX i p TYPE', 'INDEX i flag TYPE') FROM file({metadata:String}, 'RawBLOB');
    INSERT INTO FUNCTION file({metadata:String}, 'RawBLOB') SELECT * FROM file({copy:String}, 'RawBLOB')"

$CLICKHOUSE_LOCAL --path="$data" -q "
    -- A new definition is rejected.
    CREATE TABLE t_index_new (p UInt8, flag UInt8 ALIAS p IN t_index_attach_keys, INDEX i flag TYPE minmax GRANULARITY 1)
    ENGINE = MergeTree ORDER BY p; -- { serverError BAD_ARGUMENTS }

    INSERT INTO t_index_attach VALUES (1), (2);
    SELECT p, flag FROM t_index_attach ORDER BY p;

    DETACH TABLE t_index_attach;
    ATTACH TABLE t_index_attach;
    SELECT p, flag FROM t_index_attach ORDER BY p;

    -- An unrelated ALTER does not break the existing index.
    ALTER TABLE t_index_attach ADD COLUMN x UInt8;
    SELECT p, flag, x FROM t_index_attach ORDER BY p;

    -- A new index over the same column is rejected.
    ALTER TABLE t_index_attach ADD INDEX j flag TYPE minmax GRANULARITY 1; -- { serverError BAD_ARGUMENTS }

    -- So is an ALTER that makes an existing index read a table.
    ALTER TABLE t_index_attach ADD COLUMN y UInt8 ALIAS x, ADD INDEX k y TYPE minmax GRANULARITY 1;
    ALTER TABLE t_index_attach MODIFY COLUMN y UInt8 ALIAS x IN t_index_attach_keys; -- { serverError BAD_ARGUMENTS }"

rm -rf "$data" "$data.sql"
