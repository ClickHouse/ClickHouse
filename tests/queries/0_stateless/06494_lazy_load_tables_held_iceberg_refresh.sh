#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# In a database with `lazy_load_tables` a direct read of a data lake table must use the current state of the table:
# 1. https://github.com/ClickHouse/ClickHouse/issues/135478 The catalog keeps the stand-in of a loaded table while
#    a query uses it. A read through this stand-in must see the commits made since the last query.
# 2. The first read of a table that is not loaded yet must be analyzed with the current schema, not with the columns
#    of the `CREATE` query.
# `writer` and `writer_cold` are second table objects over the same Iceberg tables, standing in for an external writer.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB_LAZY="${CLICKHOUSE_DATABASE}_lazy"
DIR="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}/"
DIR_COLD="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}_cold/"
READER="${CLICKHOUSE_DATABASE}_reader"

kill_reader() {
    ${CLICKHOUSE_CLIENT} -q "KILL QUERY WHERE query_id = '${READER}' SYNC SETTINGS kill_throw_if_noop = 0 FORMAT Null" 2>/dev/null
}
cleanup() {
    kill_reader
    ${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS \`${DB_LAZY}\` SYNC" 2>/dev/null
    rm -rf "${DIR}" "${DIR_COLD}"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg 1 --iceberg_delete_data_on_drop 0 -m -q "
    CREATE DATABASE \`${DB_LAZY}\` ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    CREATE TABLE \`${DB_LAZY}\`.t_lake (k Int64) ENGINE = IcebergLocal('${DIR}', 'Parquet');
    INSERT INTO \`${DB_LAZY}\`.t_lake SELECT number FROM numbers(100);
    CREATE TABLE writer ENGINE = IcebergLocal('${DIR}', 'Parquet');
    CREATE TABLE \`${DB_LAZY}\`.t_cold (k Int64, n Int32) ENGINE = IcebergLocal('${DIR_COLD}', 'Parquet');
    INSERT INTO \`${DB_LAZY}\`.t_cold SELECT number, number FROM numbers(10);
    CREATE TABLE writer_cold ENGINE = IcebergLocal('${DIR_COLD}', 'Parquet');
    DETACH DATABASE \`${DB_LAZY}\`;
    ATTACH DATABASE \`${DB_LAZY}\`;
"

# The reader loads the table through the stand-in and holds it until it is killed. The limit is lifted because
# `sleepEachRow` would otherwise throw `TOO_SLOW` for a block longer than three rows.
${CLICKHOUSE_CLIENT} --query_id "${READER}" --function_sleep_max_microseconds_per_block 0 -q "
    SELECT sleepEachRow(1) FROM \`${DB_LAZY}\`.t_lake FORMAT Null" >/dev/null 2>&1 &

for _ in {1..600}
do
    [ "$(${CLICKHOUSE_CLIENT} -q "SELECT is_loaded FROM system.tables WHERE database = '${DB_LAZY}' AND name = 't_lake'")" = 1 ] && break
    sleep 0.1
done

${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg 1 --iceberg_delete_data_on_drop 0 -m -q "
    -- Pins the current state of the Iceberg table in the loaded storage.
    SELECT 'merge()', count(), sum(k) FROM merge('${DB_LAZY}', '^t_lake\$');
    INSERT INTO writer VALUES (1000);
    SELECT 'direct', count(), sum(k) FROM \`${DB_LAZY}\`.t_lake;
    SELECT 'reader is running', count() FROM system.processes WHERE query_id = '${READER}';
    DROP TABLE writer;
"

kill_reader
wait

# The direct `SELECT` must be the first query that uses `t_cold` after `ATTACH DATABASE`.
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg 1 --iceberg_delete_data_on_drop 0 -m -q "
    ALTER TABLE writer_cold RENAME COLUMN k TO v;
    INSERT INTO writer_cold VALUES (100, 100);
    DETACH DATABASE \`${DB_LAZY}\`;
    ATTACH DATABASE \`${DB_LAZY}\`;
    SELECT engine, is_loaded FROM system.tables WHERE database = '${DB_LAZY}' AND name = 't_cold';
    SELECT 'not loaded, renamed column', count(), sum(v) FROM \`${DB_LAZY}\`.t_cold;

    ALTER TABLE writer_cold MODIFY COLUMN n Int64;
    INSERT INTO writer_cold VALUES (200, 10000000000);
    DETACH DATABASE \`${DB_LAZY}\`;
    ATTACH DATABASE \`${DB_LAZY}\`;
    SELECT engine, is_loaded FROM system.tables WHERE database = '${DB_LAZY}' AND name = 't_cold';
    SELECT 'not loaded, wider type', toTypeName(any(n)), sum(n) FROM \`${DB_LAZY}\`.t_cold;
    DROP TABLE writer_cold;
"
