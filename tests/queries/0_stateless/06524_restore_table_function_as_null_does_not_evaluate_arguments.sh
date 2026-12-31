#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `RESTORE` with `restore_replace_external_table_functions_to_null` creates a `Null` table instead of `AS url(...)` and discards
# the arguments of the function. It must not evaluate them: a backup made before `CREATE TABLE ... AS url(...)` stored the
# values still has the expressions, and they can read a dictionary that is not on this server.
#
# `CREATE` can't store such a definition any more, so it is written to the metadata file.

WORK_DIR="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "$WORK_DIR"

$CLICKHOUSE_LOCAL --path "$WORK_DIR" < /dev/null --query "
    CREATE DICTIONARY d (id UInt64, url String DEFAULT 'http://127.0.0.1:1/data')
        PRIMARY KEY id SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0);
    CREATE TABLE src (x UInt8) AS url('http://127.0.0.1:1/data', 'CSV', 'x UInt8');
"

sed -i "s#url('http://127.0.0.1:1/data', #url(dictGet('default.d', 'url', toUInt64(1)), #" "$WORK_DIR"/store/*/*/src.sql
grep -c -F "AS url(dictGet('default.d', 'url', toUInt64(1)), 'CSV', 'x UInt8')" "$WORK_DIR"/store/*/*/src.sql

$CLICKHOUSE_LOCAL --path "$WORK_DIR" < /dev/null --query "
    BACKUP TABLE src TO Memory('b') FORMAT Null;

    -- A function that is created keeps the value of the argument.
    RESTORE TABLE src AS r_url FROM Memory('b') SETTINGS allow_nondeterministic_engine_arguments = 1 FORMAT Null;
    SELECT engine, position(create_table_query, 'http://127.0.0.1:1/data') > 0 FROM system.tables WHERE database = currentDatabase() AND name = 'r_url';

    DROP TABLE r_url;
    DROP TABLE src;
    DROP DICTIONARY d;

    RESTORE TABLE src AS r_url_without_dictionary FROM Memory('b')
        SETTINGS allow_nondeterministic_engine_arguments = 1 FORMAT Null; -- { serverError BAD_ARGUMENTS }

    RESTORE TABLE src AS r_null FROM Memory('b')
        SETTINGS restore_replace_external_table_functions_to_null = 1, allow_different_table_def = 1,
            allow_nondeterministic_engine_arguments = 1 FORMAT Null;

    -- The discarded arguments are not checked to be deterministic either. The error is about the definition.
    RESTORE TABLE src AS r_null_same_def FROM Memory('b')
        SETTINGS restore_replace_external_table_functions_to_null = 1 FORMAT Null; -- { serverError CANNOT_RESTORE_TABLE }

    SELECT name, engine FROM system.tables WHERE database = currentDatabase() ORDER BY name;
"

rm -rf "$WORK_DIR"
