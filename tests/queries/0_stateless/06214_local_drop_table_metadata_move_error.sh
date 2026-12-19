#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: uses failpoint

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

data_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_local"
trap 'rm -rf "${data_dir}"' EXIT

${CLICKHOUSE_LOCAL} --path "${data_dir}" --multiquery --query "
CREATE TABLE mt (n UInt64) ENGINE = MergeTree ORDER BY n;
INSERT INTO mt VALUES (1);
SYSTEM ENABLE FAILPOINT database_atomic_drop_table_before_metadata_move;
DROP TABLE mt; -- { serverError FAULT_INJECTED }
INSERT INTO mt VALUES (2);
OPTIMIZE TABLE mt FINAL;
SELECT n FROM mt ORDER BY n;
DROP TABLE mt SYNC;
EXISTS TABLE mt;
"
