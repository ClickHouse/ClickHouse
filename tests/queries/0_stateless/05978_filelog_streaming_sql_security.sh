#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table of a streaming engine without `SQL SECURITY`, the default unless the server setting
# `apply_default_sql_security_to_streaming_tables` is enabled, parses without a user and needs no grant to be created,
# also with `CREATE TABLE ... AS`, which can't have the clause, or restored. So does `SQL SECURITY INVOKER`, while another
# definer requires `SET DEFINER`. How the data is parsed is checked in `05981_filelog_definer_values_subquery_access_denied`,
# the DDL that all streaming engines share, such as `SQL SECURITY NONE`, in `05995_kafka_sql_security_definer_ddl`.

# Users and a directory in `user_files` are global names, and the flaky check runs several copies of one test at
# once, so they carry the pid as well as the unique name.
NAME="${CLICKHOUSE_TEST_UNIQUE_NAME}_$$"
USER="low_${NAME}"
RESTORER="restorer_${NAME}"
DIR="${NAME}_dir"
DB="${CLICKHOUSE_DATABASE}"
BACKUP="Disk('backups', '${NAME}')"

rm -rf "${USER_FILES_PATH:?}/${DIR}"
mkdir -p "${USER_FILES_PATH}/${DIR}"

function expect_error()
{
    local pattern=$1
    shift
    ${CLICKHOUSE_CLIENT} "$@" 2>&1 | grep -o -m1 "${pattern}"
}

${CLICKHOUSE_CLIENT} -q "
    DROP USER IF EXISTS ${USER}, ${RESTORER};
    CREATE USER ${USER}, ${RESTORER};
    GRANT CREATE TABLE ON ${DB}.* TO ${USER}, ${RESTORER};
    GRANT READ, WRITE ON FILE TO ${USER}, ${RESTORER};
    GRANT TABLE ENGINE ON FileLog, READ ON DISK TO ${RESTORER};"

echo "-- a table without SQL SECURITY needs no grant"
${CLICKHOUSE_CLIENT} --user "${USER}" -q "CREATE TABLE ${DB}.fl_plain (k String) ENGINE = FileLog('${DIR}/', 'Values')"
${CLICKHOUSE_CLIENT} -q "SELECT create_table_query NOT LIKE '%SQL SECURITY%' FROM system.tables WHERE database = '${DB}' AND name = 'fl_plain'"

echo "-- SQL SECURITY INVOKER needs no grant"
${CLICKHOUSE_CLIENT} --user "${USER}" -q "CREATE TABLE ${DB}.fl_invoker (k String) ENGINE = FileLog('${DIR}/', 'Values') SQL SECURITY INVOKER"
${CLICKHOUSE_CLIENT} -q "SELECT create_table_query LIKE '%SQL SECURITY INVOKER%' FROM system.tables WHERE database = '${DB}' AND name = 'fl_invoker'"

${CLICKHOUSE_CLIENT} --user "${USER}" -q "CREATE TABLE ${DB}.fl_definer (k String) ENGINE = FileLog('${DIR}/', 'Values') SQL SECURITY DEFINER"

echo "-- SQL SECURITY NONE is refused before its grant is checked"
expect_error "SQL SECURITY NONE is not supported" --user "${USER}" -q "CREATE TABLE ${DB}.fl_none (k String) ENGINE = FileLog('${DIR}/', 'Values') SQL SECURITY NONE"

echo "-- CREATE TABLE ... AS, which can't have SQL SECURITY, needs no grant"
${CLICKHOUSE_CLIENT} -q "GRANT SHOW COLUMNS, SELECT ON ${DB}.fl_definer TO ${USER}"
${CLICKHOUSE_CLIENT} --user "${USER}" -q "CREATE TABLE ${DB}.fl_as AS ${DB}.fl_definer"
${CLICKHOUSE_CLIENT} -q "SELECT create_table_query NOT LIKE '%SQL SECURITY%' FROM system.tables WHERE database = '${DB}' AND name = 'fl_as'"

echo "-- MODIFY SQL SECURITY requires the same grants as CREATE"
${CLICKHOUSE_CLIENT} -q "GRANT ALTER ON ${DB}.fl_definer TO ${USER}"
expect_error "SET DEFINER ON" --user "${USER}" -q "ALTER TABLE ${DB}.fl_definer MODIFY DEFINER = ${RESTORER}"
expect_error "SQL SECURITY NONE is not supported" --user "${USER}" -q "ALTER TABLE ${DB}.fl_definer MODIFY SQL SECURITY NONE"

echo "-- MODIFY SQL SECURITY changes the definer"
${CLICKHOUSE_CLIENT} -q "ALTER TABLE ${DB}.fl_invoker MODIFY SQL SECURITY DEFINER DEFINER = ${USER}"
${CLICKHOUSE_CLIENT} -q "SELECT create_table_query LIKE '%DEFINER = ${USER} SQL SECURITY DEFINER%' FROM system.tables WHERE database = '${DB}' AND name = 'fl_invoker'"

# A table without the clause, as created before it existed.
${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE ${DB}.fl_legacy (k String) ENGINE = FileLog('${DIR}/', 'Values');
    BACKUP TABLE ${DB}.fl_legacy, TABLE ${DB}.fl_definer TO ${BACKUP} FORMAT Null;
    DROP TABLE ${DB}.fl_legacy, ${DB}.fl_definer SYNC;"

function restore()
{
    expect_error "ACCESS_DENIED" --user "${RESTORER}" -q "RESTORE TABLE ${DB}.$1 FROM ${BACKUP} FORMAT Null"
}

echo "-- RESTORE of a table without SQL SECURITY needs no grant, of a table of another definer SET DEFINER"
${CLICKHOUSE_CLIENT} --user "${RESTORER}" -q "RESTORE TABLE ${DB}.fl_legacy FROM ${BACKUP} FORMAT Null"
restore fl_definer
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '${DB}' AND name = 'fl_definer'"

# `Null` does not support the clause, so replacing the engine drops it, and `SET DEFINER` is not required.
echo "-- with restore_replace_external_engines_to_null, SET DEFINER is not required"
${CLICKHOUSE_CLIENT} -q "GRANT TABLE ENGINE ON Null TO ${RESTORER}"
${CLICKHOUSE_CLIENT} --user "${RESTORER}" -q "
    RESTORE TABLE ${DB}.fl_definer AS ${DB}.null_definer FROM ${BACKUP}
    SETTINGS restore_replace_external_engines_to_null = 1, allow_different_table_def = 1 FORMAT Null"
${CLICKHOUSE_CLIENT} -q "
    SELECT name, engine, create_table_query LIKE '%SQL SECURITY%'
    FROM system.tables WHERE database = '${DB}' AND startsWith(name, 'null_') ORDER BY name"

${CLICKHOUSE_CLIENT} -q "GRANT SET DEFINER ON ${USER} TO ${RESTORER}"
restore fl_definer
${CLICKHOUSE_CLIENT} -q "
    SELECT name, if(name = 'fl_legacy', create_table_query NOT LIKE '%SQL SECURITY%', create_table_query LIKE '%DEFINER = ${USER} SQL SECURITY DEFINER%')
    FROM system.tables WHERE database = '${DB}' AND name IN ('fl_legacy', 'fl_definer') ORDER BY name"

${CLICKHOUSE_CLIENT} -q "DROP TABLE ${DB}.fl_plain, ${DB}.fl_as, ${DB}.fl_definer, ${DB}.fl_invoker, ${DB}.fl_legacy, ${DB}.null_definer SYNC"
${CLICKHOUSE_CLIENT} -q "DROP USER ${USER}" && echo "dropped"
${CLICKHOUSE_CLIENT} -q "DROP USER ${RESTORER}"
rm -rf "${USER_FILES_PATH:?}/${DIR}"
