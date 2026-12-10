#!/usr/bin/env bash
# Tags: no-replicated-database, no-ordinary-database
# Tag no-replicated-database: tables of `Replicated` databases are not reattached.
# Tag no-ordinary-database: the test finds the internal `DETACH TABLE ... SYNC` in the log by the UUID of the table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Read only the part of `system.text_log` written since the start of the test: it can be large in CI
# and exceed `max_rows_to_read`.
start_time=$($CLICKHOUSE_CLIENT -q "SELECT toUnixTimestamp(now())")

# `reattach_tables_before_query_execution_probability` runs `DETACH` and `ATTACH` with full access,
# so it requires `ALL ON *.*`: it must not reattach a table whose engine takes its configuration from a named collection
# which the user has no access to, because the user could not `ATTACH` such a table itself.

user="user_05769_${CLICKHOUSE_DATABASE}"
collection="collection_05769_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
    DROP NAMED COLLECTION IF EXISTS $collection;
    CREATE NAMED COLLECTION $collection AS url = 'http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+1', format = 'TSV';
    CREATE TABLE t_url (x UInt64) ENGINE = URL($collection);
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH no_password;
    GRANT CURRENT GRANTS ON *.* TO $user;
    REVOKE NAMED COLLECTION ON $collection FROM $user;
"

uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 't_url'")

# Both the internal `DETACH TABLE ... SYNC` and, with `database_atomic_wait_for_drop_and_detach_synchronously`,
# the internal `ATTACH TABLE` log this message, so check only whether it is there.
function was_reattached()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM FLUSH LOGS text_log;
        SELECT count() > 0 FROM system.text_log WHERE event_date >= yesterday() AND event_time >= toDateTime($start_time)
            AND message = 'Waiting for detached table $uuid to be no longer in use'"
}

$CLICKHOUSE_CLIENT --user "$user" -q "SELECT 1 FORMAT Null SETTINGS reattach_tables_before_query_execution_probability = 1"
echo "user without NAMED COLLECTION, reattached: $(was_reattached)"
$CLICKHOUSE_CLIENT -q "EXISTS TABLE t_url"

$CLICKHOUSE_CLIENT -q "GRANT NAMED COLLECTION ON $collection TO $user"

# The check whether the table is in use is a short probe of its locks, which can fail under load
# (e.g. a background task holds the table lock), and then the table is skipped. Retry until it is reattached.
reattached=0
for _ in {1..100}
do
    $CLICKHOUSE_CLIENT --user "$user" -q "SELECT 1 FORMAT Null SETTINGS reattach_tables_before_query_execution_probability = 1"
    reattached=$(was_reattached)
    [[ "$reattached" == 1 ]] && break
done
echo "user with NAMED COLLECTION, reattached: $reattached"
$CLICKHOUSE_CLIENT -q "SELECT * FROM t_url"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE t_url;
    DROP USER $user;
    DROP NAMED COLLECTION $collection;
"
