#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A skip index over an ALIAS column that expands to IN <table> is accepted only for a definition stored
# before that check existed. It must not spread to new definitions: neither to a table copied with
# CREATE TABLE ... AS, nor through an ALTER that changes the expanded expression of the index.
# The table is stored in a clickhouse-local data directory, its stored definition is rewritten to carry
# such an index, and the next start loads it.

data="${CLICKHOUSE_TMP:?}/06037_data"
rm -rf "$data" "$data.sql"

$CLICKHOUSE_LOCAL --path="$data" -q "
    CREATE TABLE t_legacy_keys_set (p UInt8) ENGINE = Set;
    INSERT INTO t_legacy_keys_set VALUES (1);
    CREATE TABLE t_legacy_keys_mt (p UInt8) ENGINE = MergeTree ORDER BY p;
    INSERT INTO t_legacy_keys_mt VALUES (2);
    CREATE TABLE t_legacy (p UInt8, flag UInt8 ALIAS p IN t_legacy_keys_set, INDEX i p TYPE minmax GRANULARITY 1)
    ENGINE = MergeTree ORDER BY p;"

$CLICKHOUSE_LOCAL --param_metadata="$data/metadata/default/t_legacy.sql" --param_copy="$data.sql" -q "
    SET engine_file_truncate_on_insert = 1;
    INSERT INTO FUNCTION file({copy:String}, 'RawBLOB')
        SELECT replaceOne(raw_blob, 'INDEX i p TYPE', 'INDEX i flag TYPE') FROM file({metadata:String}, 'RawBLOB');
    INSERT INTO FUNCTION file({metadata:String}, 'RawBLOB') SELECT * FROM file({copy:String}, 'RawBLOB')"

$CLICKHOUSE_LOCAL --path="$data" -q "
    CREATE TABLE t_legacy_copy AS t_legacy; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE t_legacy_copy CLONE AS t_legacy; -- { serverError BAD_ARGUMENTS }

    ALTER TABLE t_legacy MODIFY COLUMN flag UInt8 ALIAS p IN t_legacy_keys_mt; -- { serverError BAD_ARGUMENTS }

    INSERT INTO t_legacy VALUES (1), (2);
    SELECT p, flag FROM t_legacy ORDER BY p;"

rm -rf "$data" "$data.sql"
