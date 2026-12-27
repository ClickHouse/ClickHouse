#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: `ON CLUSTER` another cluster than the one of a `Replicated` database is not supported in it

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The engines `MSSQL` and `Oracle` read a named collection like the other external engines, so the worker of an
# `ON CLUSTER` query must be allowed to use it. Nothing connects to the external database at the creation of a table.

nc_mssql="nc_mssql_${CLICKHOUSE_TEST_UNIQUE_NAME}"
nc_oracle="nc_oracle_${CLICKHOUSE_TEST_UNIQUE_NAME}"

cleanup()
{
    for engine in mssql oracle; do
        ${CLICKHOUSE_CLIENT} -m -q "DROP TABLE IF EXISTS ${engine}_local; DROP TABLE IF EXISTS ${engine}_cluster;"
    done
    ${CLICKHOUSE_CLIENT} -m -q "DROP NAMED COLLECTION IF EXISTS $nc_mssql; DROP NAMED COLLECTION IF EXISTS $nc_oracle;"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m -q "
    CREATE NAMED COLLECTION $nc_mssql AS host = '127.0.0.1', port = 1, database = 'd', table = 't', user = 'u', password = 'p';
    CREATE NAMED COLLECTION $nc_oracle AS host = '127.0.0.1', port = 1, service_name = 's', table = 't', user = 'u', password = 'p';"

for engine in MSSQL Oracle
do
    lower=$(echo "$engine" | tr '[:upper:]' '[:lower:]')
    nc="nc_${lower}_${CLICKHOUSE_TEST_UNIQUE_NAME}"
    for where in local cluster
    do
        on_cluster=""
        [ "$where" = "cluster" ] && on_cluster="ON CLUSTER test_shard_localhost"
        ${CLICKHOUSE_CLIENT} --enable_mssql 1 --enable_oracle 1 --distributed_ddl_output_mode=throw -q "
            CREATE TABLE ${lower}_${where} ${on_cluster} (x UInt32) ENGINE = ${engine}($nc)" 2>&1 | grep -v "^test_shard_localhost" | grep -o "ACCESS_DENIED" | head -1
        echo "$engine, $where: $(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = '${lower}_${where}'")"
    done
done
