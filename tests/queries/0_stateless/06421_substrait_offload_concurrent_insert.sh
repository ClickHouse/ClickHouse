#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: Substrait is not built in fast test

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The backend is this server. It takes the plan as the data of an insert that would truncate the file that the read holds.
BACKEND="${CLICKHOUSE_DATABASE}_backend"
INSERT="query_id=${CLICKHOUSE_DATABASE}_insert&engine_file_truncate_on_insert=1&lock_acquire_timeout=0&query=INSERT+INTO+t+FORMAT+RawBLOB%0A"

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t (s String) ENGINE = File(Parquet);
    INSERT INTO t VALUES ('a');
    CREATE NAMED COLLECTION $BACKEND AS url = '${CLICKHOUSE_URL}&$INSERT';
"

# The test profile sets limits, and a step with a limit is not offloaded.
$CLICKHOUSE_CLIENT --query "
    SELECT s FROM t
    SETTINGS max_rows_to_read = 0, max_bytes_to_read = 0, max_bytes_to_read_leaf = 0, substrait_backend = '$BACKEND'" 2>&1 \
    | grep -o -m1 'TIMEOUT_EXCEEDED'

$CLICKHOUSE_CLIENT --query "DROP NAMED COLLECTION $BACKEND"
