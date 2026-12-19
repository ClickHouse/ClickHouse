#!/usr/bin/env bash
# Tags: no-fasttest

set -euo pipefail

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE_DIR=$(mktemp -d "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.XXXXXX")
BASE_DIR=$(cd "${BASE_DIR}" && pwd)
trap 'rm -rf "${BASE_DIR}"' EXIT

echo 'literal_last'
${CLICKHOUSE_LOCAL} --path "${BASE_DIR}/literal_last/local_data" --allow_insert_into_iceberg=1 --multiquery --query "
    CREATE TABLE t (s Tuple(v Tuple(x Int64)), \`s.v\` Tuple(x Int64))
    ENGINE = IcebergLocal('${BASE_DIR}/literal_last/table/')
    PARTITION BY \`s.v.x\`;
    SELECT JSONExtractInt(json, 'partition-specs', 1, 'fields', 1, 'source-id') =
           JSONExtractInt(json, 'schemas', 1, 'fields', 1, 'type', 'fields', 1, 'type', 'fields', 1, 'id')
    FROM file('${BASE_DIR}/literal_last/table/metadata/v1.metadata.json', JSONAsString, 'json String');
    INSERT INTO t VALUES (tuple(tuple(12)), tuple(99)), (tuple(tuple(22)), tuple(88));
    SELECT partition FROM system.iceberg_files
    WHERE database = currentDatabase() AND table = 't' ORDER BY partition;
" < /dev/null

echo 'literal_first'
${CLICKHOUSE_LOCAL} --path "${BASE_DIR}/literal_first/local_data" --allow_insert_into_iceberg=1 --multiquery --query "
    CREATE TABLE t (\`s.v\` Tuple(x Int64), s Tuple(v Tuple(x Int64)))
    ENGINE = IcebergLocal('${BASE_DIR}/literal_first/table/')
    PARTITION BY \`s.v.x\`;
    SELECT JSONExtractInt(json, 'partition-specs', 1, 'fields', 1, 'source-id') =
           JSONExtractInt(json, 'schemas', 1, 'fields', 2, 'type', 'fields', 1, 'type', 'fields', 1, 'id')
    FROM file('${BASE_DIR}/literal_first/table/metadata/v1.metadata.json', JSONAsString, 'json String');
    INSERT INTO t VALUES (tuple(99), tuple(tuple(12))), (tuple(88), tuple(tuple(22)));
    SELECT partition FROM system.iceberg_files
    WHERE database = currentDatabase() AND table = 't' ORDER BY partition;
" < /dev/null

