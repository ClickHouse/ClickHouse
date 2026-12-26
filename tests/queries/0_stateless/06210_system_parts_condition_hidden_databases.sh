#!/usr/bin/env bash

# A user with SELECT on system.parts and similar system tables, but without SHOW on a database or table, must not
# learn its name through the WHERE condition: a condition that throws on a hidden name (throwIf, toUInt64) must
# behave as if the object did not exist.
# Suppress style check: database=$CLICKHOUSE_DATABASE

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

db="${CLICKHOUSE_DATABASE}"
hidden="${db}_hidden"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
session="${CLICKHOUSE_TEST_UNIQUE_NAME}_victim"
tables="parts parts_columns projection_parts projection_parts_columns detached_parts data_skipping_indices projections constraints iceberg_files"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${user}"
    for d in "${hidden}" "${db}_col" "${db}_wild"; do
        ${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS ${d}"
    done
}
trap cleanup EXIT

shape="(x UInt8, INDEX ix x TYPE minmax GRANULARITY 1, PROJECTION p (SELECT x ORDER BY x), CONSTRAINT c CHECK x < 100) ENGINE = MergeTree ORDER BY x SETTINGS add_minmax_index_for_numeric_columns = 0"

${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE ${db}.visible ${shape};
    INSERT INTO ${db}.visible VALUES (1);
    CREATE TABLE ${db}.secret_name (x UInt8) ENGINE = MergeTree ORDER BY x;
    INSERT INTO ${db}.secret_name VALUES (1);
    CREATE DATABASE ${hidden};
    CREATE TABLE ${hidden}.t ${shape};
    INSERT INTO ${hidden}.t VALUES (1);
    CREATE DATABASE ${db}_col;
    CREATE TABLE ${db}_col.c (x UInt8, y UInt8) ENGINE = MergeTree ORDER BY x;
    INSERT INTO ${db}_col.c VALUES (1, 1);
    CREATE DATABASE ${db}_wild;
    CREATE TABLE ${db}_wild.abc (x UInt8) ENGINE = MergeTree ORDER BY x;
    INSERT INTO ${db}_wild.abc VALUES (1);
    CREATE TABLE ${db}_wild.ab_detached (x UInt8) ENGINE = MergeTree ORDER BY x;
    INSERT INTO ${db}_wild.ab_detached VALUES (1);
    ALTER TABLE ${db}_wild.ab_detached DETACH PARTITION tuple();
    CREATE USER ${user} IDENTIFIED WITH PLAINTEXT_PASSWORD BY 'hello';
    GRANT SELECT ON ${db}.visible TO ${user};
    GRANT SELECT(x) ON ${db}_col.c TO ${user};
    GRANT SELECT ON ${db}_wild.ab* TO ${user};
"
for t in ${tables}; do
    ${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON system.${t} TO ${user}"
done

# Prints the result, or only the error code, so that no name can reach the reference.
probe()
{
    local out
    if out=$(${CLICKHOUSE_CLIENT} --user "${user}" --password hello -q "$1" 2>&1); then
        echo "${out}"
    else
        echo "${out}" | grep -oE 'Code: [0-9]+' | head -n 1
    fi
}

echo "hidden database"
for t in ${tables}; do
    echo "${t}" \
        "$(probe "SELECT count() FROM system.${t} WHERE database IN ('${db}', '${hidden}') AND NOT throwIf(database = '${hidden}')")" \
        "$(probe "SELECT count() FROM system.${t} WHERE database IN ('${db}', '${hidden}') AND NOT throwIf(database = '${hidden}_wrong')")"
done

echo "hidden database name in an exception"
for t in parts data_skipping_indices projections constraints iceberg_files; do
    echo "${t}" "$(probe "SELECT count() FROM system.${t} WHERE database LIKE '${db}%' AND toUInt64(if(database IN ('${db}', '${db}_col', '${db}_wild'), '1', database)) > 10")"
done

echo "hidden table"
probe "SELECT count() FROM system.iceberg_files WHERE database = '${db}' AND NOT throwIf(table = 'secret_name')"
probe "SELECT count() FROM system.iceberg_files WHERE database = '${db}' AND NOT throwIf(table = 'secret_wrong')"

echo "temporary table of another session"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&session_id=${session}" -d "CREATE TEMPORARY TABLE tmp_secret (x UInt8) ENGINE = Memory"
probe "SELECT count() FROM system.iceberg_files WHERE database = '_temporary_and_external_tables' AND NOT throwIf(startsWith(table, '_tmp_'))"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&session_id=${session}" -d "DROP TEMPORARY TABLE tmp_secret"

echo "visible objects"
probe "SELECT countIf(database = '${db}'), countIf(database = '${db}_col'), countIf(database = '${db}_wild') FROM system.parts WHERE database LIKE '${db}%' AND active"
probe "SELECT count() FROM system.data_skipping_indices WHERE database = '${db}'"
probe "SELECT count() FROM system.projections WHERE database = '${db}'"
probe "SELECT count() FROM system.constraints WHERE database = '${db}'"
probe "SELECT count() FROM system.detached_parts WHERE database = '${db}_wild'"

echo "full access"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.parts WHERE database LIKE '${db}%' AND active"
