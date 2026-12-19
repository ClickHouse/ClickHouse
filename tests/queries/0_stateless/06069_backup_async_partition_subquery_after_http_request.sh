#!/usr/bin/env bash
# Tags: no-distributed-plan
# Tag no-distributed-plan: the distributed plan of the subquery crashes the server, https://github.com/ClickHouse/ClickHouse/issues/141344

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An HTTP request with `BACKUP ... ASYNC` or `RESTORE ... ASYNC` ends before the background backup
# or restore evaluates the subquery in `PARTITION`. The pipeline of that subquery must not call
# the callbacks that the HTTP handler set for the request: they refer to the stack of the handler.

$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE IF EXISTS t;
    CREATE TABLE t (x UInt64) ENGINE = MergeTree PARTITION BY x ORDER BY x;
    INSERT INTO t VALUES (0), (1), (2), (3);
"

backup_dest="Disk('backups', '${CLICKHOUSE_DATABASE}_06069')"
$CLICKHOUSE_CLIENT -q "BACKUP TABLE t TO $backup_dest FORMAT Null"

partition="PARTITION tuple((SELECT toUInt64(count() % 4) FROM numbers(10000000)))"
id_prefix="${CLICKHOUSE_DATABASE}_06069"

for i in {1..10}
do
    # The progress in HTTP headers needs the progress callback of the handler.
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&send_progress_in_http_headers=1&http_headers_progress_interval_ms=0" \
        -d "BACKUP TABLE t $partition TO Null SETTINGS id = '${id_prefix}_backup_progress_$i' ASYNC FORMAT Null"

    # `readonly` with `cancel_http_readonly_queries_on_client_close` adds the check of the client connection.
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&readonly=2&cancel_http_readonly_queries_on_client_close=1" \
        -d "BACKUP TABLE t $partition TO Null SETTINGS id = '${id_prefix}_backup_readonly_$i' ASYNC FORMAT Null"

    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&send_progress_in_http_headers=1&http_headers_progress_interval_ms=0" \
        -d "RESTORE TABLE t AS t_restored_$i $partition FROM $backup_dest SETTINGS id = '${id_prefix}_restore_progress_$i' ASYNC FORMAT Null"
done

for _ in {1..600}
do
    in_progress=$($CLICKHOUSE_CLIENT -q "
        SELECT count() FROM system.backups
        WHERE startsWith(id, '${id_prefix}_') AND status IN ('CREATING_BACKUP', 'RESTORING')")
    [ "$in_progress" = "0" ] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "
    SELECT replaceRegexpOne(substring(id, length('${id_prefix}_') + 1), '_[0-9]+$', '') AS kind, status, count(), any(error)
    FROM system.backups
    WHERE startsWith(id, '${id_prefix}_')
    GROUP BY kind, status
    ORDER BY kind, status"

$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND startsWith(name, 't_restored_')"
