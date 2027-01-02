#!/usr/bin/env bash
# Tags: no-fasttest
# `IcebergLocal` requires Avro support.

set -euo pipefail

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE_DIR=$(mktemp -d "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.XXXXXX")
BASE_DIR=$(cd "${BASE_DIR}" && pwd)
trap 'rm -rf "${BASE_DIR}"' EXIT

is_cloud=$(${CLICKHOUSE_LOCAL} --path "${BASE_DIR}/local_data" --allow_insert_into_iceberg=1 --multiquery --query "
CREATE TABLE t (id Int32, s Tuple(v Int64))
ENGINE = IcebergLocal('${BASE_DIR}/table/')
PARTITION BY s.v
SETTINGS iceberg_format_version = 2;
INSERT INTO t VALUES (1, tuple(42)), (2, tuple(42));
ALTER TABLE t DELETE WHERE id = 1;

-- The partition spec still references the nested \`Int64\` field after the literal column is added.
ALTER TABLE t ADD COLUMN \`s.v\` Nullable(Bool);
SELECT value FROM system.build_options WHERE name = 'CLICKHOUSE_CLOUD';
" < /dev/null)

# The new literal column must not become the source of the existing partition spec.
if ${CLICKHOUSE_LOCAL} --path "${BASE_DIR}/writer" --allow_insert_into_iceberg=1 --multiquery --query "
    CREATE TABLE t ENGINE = IcebergLocal('${BASE_DIR}/table/');
    INSERT INTO t VALUES (3, tuple(43), true);
" < /dev/null >"${BASE_DIR}/insert.log" 2>&1; then
    exit 1
fi
grep -qF 'does not resolve to source field ID' "${BASE_DIR}/insert.log"

# Only the standalone build rewrites the data files in `OPTIMIZE`.
if [[ "${is_cloud}" != "1" ]]; then
    if ${CLICKHOUSE_LOCAL} --path "${BASE_DIR}/optimizer" --allow_insert_into_iceberg=1 --multiquery --query "
        CREATE TABLE t (id Int32, s Tuple(v Tuple(x Int64)))
        ENGINE = IcebergLocal('${BASE_DIR}/deep/')
        PARTITION BY s.v.x SETTINGS iceberg_format_version = 2;
        INSERT INTO t VALUES (1, tuple(tuple(42))), (2, tuple(tuple(42)));
        ALTER TABLE t DELETE WHERE id = 1;
        -- The leaf still resolves by ID, but the literal column hides its parent struct.
        ALTER TABLE t ADD COLUMN \`s.v\` Nullable(Int64);
        DROP TABLE t;
        CREATE TABLE t ENGINE = IcebergLocal('${BASE_DIR}/deep/');
        OPTIMIZE TABLE t FINAL SETTINGS allow_experimental_iceberg_compaction = 1;
    " < /dev/null >"${BASE_DIR}/optimize.log" 2>&1; then
        exit 1
    fi
    grep -qF 'shares its path with another field' "${BASE_DIR}/optimize.log"
    [[ $(${CLICKHOUSE_LOCAL} --query "SELECT id, s FROM icebergLocal('${BASE_DIR}/deep/')" < /dev/null) == $'2\t((42))' ]]
fi

${CLICKHOUSE_LOCAL} --path "${BASE_DIR}/reader" --allow_insert_into_iceberg=1 --multiquery --query "
CREATE TABLE reopened ENGINE = IcebergLocal('${BASE_DIR}/table/');
SELECT content, partition FROM system.iceberg_files
WHERE database = currentDatabase() AND table = 'reopened' ORDER BY content, partition;
ALTER TABLE reopened DROP PARTITION 1;
SELECT id, s FROM reopened;
" < /dev/null
