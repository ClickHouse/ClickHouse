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
CREATE TABLE t (id Int32, s Tuple(v Int64))
ENGINE = IcebergLocal('${BASE_DIR}/table/')
PARTITION BY s.v
SETTINGS iceberg_format_version = 2;
INSERT INTO t VALUES (1, tuple(42)), (2, tuple(42)), (3, tuple(43)), (4, tuple(43));

ALTER TABLE t DELETE WHERE id IN (1, 3);
SELECT id, s.v FROM t ORDER BY id;

ALTER TABLE t UPDATE s = tuple(44) WHERE id = 2;
SELECT id, s.v FROM t ORDER BY id;

SELECT * FROM t ORDER BY id;
" < /dev/null

