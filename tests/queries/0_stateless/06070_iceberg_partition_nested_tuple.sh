#!/usr/bin/env bash
# Tags: no-fasttest

set -euo pipefail

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE_DIR=$(mktemp -d "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.XXXXXX")
BASE_DIR=$(cd "${BASE_DIR}" && pwd)
trap 'rm -rf "${BASE_DIR}"' EXIT

${CLICKHOUSE_LOCAL} --path "${BASE_DIR}/local_data" --allow_insert_into_iceberg=1 --multiquery --query "
CREATE TABLE t (s Tuple(v Int64))
ENGINE = IcebergLocal('${BASE_DIR}/identity/')
PARTITION BY \`s.v\`;
SELECT JSONExtractInt(json, 'partition-specs', 1, 'fields', 1, 'source-id') =
       JSONExtractInt(json, 'schemas', 1, 'fields', 1, 'type', 'fields', 1, 'id')
FROM file('${BASE_DIR}/identity/metadata/v1.metadata.json', JSONAsString, 'json String');
INSERT INTO t VALUES (tuple(42)), (tuple(43)), (tuple(42));
SELECT s.v, count() FROM t GROUP BY s.v ORDER BY s.v;
SELECT s.v FROM t WHERE s.v = 43;
SELECT count(), uniqExact(s.v)
FROM file('${BASE_DIR}/identity/data/*.parquet', Parquet)
GROUP BY _path ORDER BY min(s.v);
DROP TABLE t;
CREATE TABLE t ENGINE = IcebergLocal('${BASE_DIR}/identity/');
INSERT INTO t VALUES (tuple(44));
SELECT s.v, count() FROM t GROUP BY s.v ORDER BY s.v;

CREATE TABLE transformed (x Int32, s Tuple(inner Tuple(v Nullable(Int32))))
ENGINE = IcebergLocal('${BASE_DIR}/transformed/')
PARTITION BY icebergTruncate(10, s.inner.v)
ORDER BY s.inner.v;
SELECT JSONExtractInt(json, 'partition-specs', 1, 'fields', 1, 'source-id') =
       JSONExtractInt(json, 'schemas', 1, 'fields', 2, 'type', 'fields', 1, 'type', 'fields', 1, 'id')
FROM file('${BASE_DIR}/transformed/metadata/v1.metadata.json', JSONAsString, 'json String');
INSERT INTO transformed VALUES
    (1, tuple(tuple(NULL))), (2, tuple(tuple(19))), (3, tuple(tuple(12))), (4, tuple(tuple(-1)));
SELECT x, s.inner.v FROM transformed ORDER BY x;
SELECT x FROM transformed WHERE s.inner.v = 12;
SELECT count(), uniqExact(icebergTruncate(10, s.inner.v)), toTypeName(s.inner.v)
FROM file('${BASE_DIR}/transformed/data/*.parquet', Parquet)
GROUP BY _path, toTypeName(s.inner.v) ORDER BY min(x);
" < /dev/null

for schema_order in literal_first literal_last; do
    if [[ "${schema_order}" == literal_first ]]; then
        schema='`s.v` Int64, s Tuple(v Int64)'
        rows='(12, tuple(99)), (22, tuple(88))'
        source_position=1
    else
        schema='s Tuple(v Int64), `s.v` Int64'
        rows='(tuple(99), 12), (tuple(88), 22)'
        source_position=2
    fi
    ${CLICKHOUSE_LOCAL} --path "${BASE_DIR}/local_${schema_order}" --allow_insert_into_iceberg=1 --multiquery --query "
        CREATE TABLE t (${schema})
        ENGINE = IcebergLocal('${BASE_DIR}/${schema_order}/')
        PARTITION BY \`s.v\`;
        SELECT JSONExtractInt(json, 'partition-specs', 1, 'fields', 1, 'source-id') =
               JSONExtractInt(json, 'schemas', 1, 'fields', ${source_position}, 'id')
        FROM file('${BASE_DIR}/${schema_order}/metadata/v1.metadata.json', JSONAsString, 'json String');
        INSERT INTO t VALUES ${rows};
        SELECT partition FROM system.iceberg_files
        WHERE database = currentDatabase() AND table = 't' ORDER BY partition;
    " < /dev/null
done

for spec in 's Tuple(v Tuple(x Int64))|s.v' \
            's Tuple(v Array(Int64))|s.v' \
            's Tuple(v Array(Int64))|s.v.size0' \
            's Tuple(v Map(String, Int64))|s.v' \
            's Tuple(v Dynamic)|s.v'; do
    IFS='|' read -r schema key <<< "${spec}"
    if ${CLICKHOUSE_LOCAL} --path "${BASE_DIR}/invalid_local" --allow_insert_into_iceberg=1 --allow_suspicious_types_in_order_by=1 --query "
        CREATE TABLE invalid (${schema})
        ENGINE = IcebergLocal('${BASE_DIR}/invalid/')
        PARTITION BY ${key} SETTINGS iceberg_format_version = 3;
    " < /dev/null >"${BASE_DIR}/invalid.log" 2>&1; then
        exit 1
    fi
    printf '%s, PARTITION BY %s: ' "${schema}" "${key}"
    grep -o 'BAD_ARGUMENTS' "${BASE_DIR}/invalid.log"
done

