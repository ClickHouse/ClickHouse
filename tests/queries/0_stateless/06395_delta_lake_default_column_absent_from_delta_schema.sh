#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: delta-kernel-rs is not in fast test
# Tag no-msan: delta-kernel-rs is not built with MSan

# A column with a `DEFAULT` that the Delta table does not have is filled by its expression.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE}"

rm -rf "$DIR"

$CLICKHOUSE_CLIENT -m -q "
SET allow_delta_lake_writes = 1, allow_delta_lake_create_table = 1;
CREATE TABLE t_seed (value Int32) ENGINE = DeltaLakeLocal('$DIR');
INSERT INTO t_seed VALUES (1), (2);
CREATE TABLE t_extended (value Int32, extra Int32 DEFAULT value + 1) ENGINE = DeltaLakeLocal('$DIR');
SELECT value, extra FROM t_extended ORDER BY value;
DROP TABLE t_seed;
DROP TABLE t_extended;
"

rm -rf "$DIR"
