#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the Parquet format is not available

# The `http_put_create_table_with_inferred_schema_if_not_exists` setting with a Parquet file. Parquet keeps its
# metadata at the end of the file, so the schema inference reads the whole body, and the INSERT reads it once more.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE_URL="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}"
DB="${CLICKHOUSE_DATABASE}"

response=$(${CLICKHOUSE_CLIENT} -q "SELECT number AS id, toString(number) AS name FROM numbers(200000) FORMAT Parquet" \
    | curl -sS -X PUT --data-binary @- \
        "${BASE_URL}/${DB}/t_parquet.Parquet?http_put_create_table_with_inferred_schema_if_not_exists=1" 2>&1)
# A successful upload returns nothing.
if [ -z "${response}" ]
then
    echo "OK"
else
    echo "${response}"
fi

${CLICKHOUSE_CLIENT} -q "
    SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 't_parquet' ORDER BY position;
    SELECT count(), sum(id), uniqExact(name) FROM t_parquet;"
