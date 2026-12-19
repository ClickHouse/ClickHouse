#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: SQLite is not in the fast test build.
# Regression: with the query plan cache enabled, a read of an external-database table (`SQLite`,
# `MySQL`, `PostgreSQL`, ...) failed with `Query is not analyzed: no query tree`: such a read builds
# the query it sends from the query tree, which a cached plan does not have. These tables are not
# cached now, and the query runs as without the cache, with its filter pushed down.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB_PATH="${USER_FILES_PATH}/${CLICKHOUSE_DATABASE}_06210.sqlite"
rm -f "${DB_PATH}"
trap 'rm -f "${DB_PATH}"' EXIT

sqlite3 "${DB_PATH}" 'CREATE TABLE t (x INTEGER);'
sqlite3 "${DB_PATH}" 'INSERT INTO t VALUES (7), (8), (9);'
chmod ugo+rw "${DB_PATH}"

$CLICKHOUSE_CLIENT --query "CREATE TABLE t_sqlite (x Int64) ENGINE = SQLite('${DB_PATH}', 't')"

SETTINGS="--allow_experimental_query_plan_cache=1 --enable_query_plan_cache=1"

for _ in 1 2; do
    # shellcheck disable=SC2086
    $CLICKHOUSE_CLIENT $SETTINGS --log_comment="06210_qpc_sqlite" --query "SELECT x FROM t_sqlite WHERE x > 7 ORDER BY x" || exit 1
done

# Neither run is served from the cache.
$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT --query "
    SELECT count(), sum(ProfileEvents['QueryPlanCacheHits'])
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06210_qpc_sqlite'"

$CLICKHOUSE_CLIENT --query "DROP TABLE t_sqlite"
