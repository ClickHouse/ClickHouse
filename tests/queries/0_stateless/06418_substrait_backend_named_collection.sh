#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: Substrait is not built in fast test

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BACKEND="${CLICKHOUSE_DATABASE}_backend"
READER="${CLICKHOUSE_DATABASE}_reader"

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t (k Int64) ENGINE = File(Parquet);
    INSERT INTO t VALUES (1);
    CREATE NAMED COLLECTION $BACKEND AS url = 'http://localhost:1';
    CREATE USER $READER;
    GRANT SELECT ON t TO $READER;
"

# The test profile sets limits, and a step with a limit is not offloaded.
QUERY="SELECT k FROM t SETTINGS max_rows_to_read = 0, max_bytes_to_read = 0, max_bytes_to_read_leaf = 0, substrait_backend"

echo 'A user without the grant on the named collection cannot use the backend'
$CLICKHOUSE_CLIENT --user "$READER" --query "$QUERY = '$BACKEND'" 2>&1 | grep -o -m1 'ACCESS_DENIED'

echo 'With the grant the server calls the backend, where nothing listens'
$CLICKHOUSE_CLIENT --query "GRANT NAMED COLLECTION ON $BACKEND TO $READER"
$CLICKHOUSE_CLIENT --user "$READER" --query "$QUERY = '$BACKEND'" 2>&1 | grep -o -m1 'POCO_EXCEPTION'

$CLICKHOUSE_CLIENT --query "
    DROP USER $READER;
    DROP NAMED COLLECTION $BACKEND;
"
