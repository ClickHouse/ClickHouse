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

# `reattach_tables_before_query_execution_probability` runs `DETACH` and `ATTACH` with full access.
# Short `ATTACH` checks `SHOW NAMED COLLECTIONS SECRETS` for an engine definition which overrides the parameters
# of a named collection, so a user without this grant must not reattach tables.

user="user_06018_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t VALUES (1);
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH no_password;
    GRANT CURRENT GRANTS ON *.* TO $user;
    REVOKE SHOW NAMED COLLECTIONS SECRETS ON * FROM $user;
"

uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 't'")

function was_reattached()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM FLUSH LOGS text_log;
        SELECT count() > 0 FROM system.text_log WHERE event_date >= yesterday() AND event_time >= toDateTime($start_time)
            AND message = 'Waiting for detached table $uuid to be no longer in use'"
}

$CLICKHOUSE_CLIENT --user "$user" -q "SELECT 1 FORMAT Null SETTINGS reattach_tables_before_query_execution_probability = 1"
echo "user without SHOW NAMED COLLECTIONS SECRETS, reattached: $(was_reattached)"

$CLICKHOUSE_CLIENT -q "GRANT SHOW NAMED COLLECTIONS SECRETS ON * TO $user"

# The check whether the table is in use is a short probe of its locks, which can fail under load
# (e.g. a background task holds the table lock), and then the table is skipped. Retry until it is reattached.
reattached=0
for _ in {1..100}
do
    $CLICKHOUSE_CLIENT --user "$user" -q "SELECT 1 FORMAT Null SETTINGS reattach_tables_before_query_execution_probability = 1"
    reattached=$(was_reattached)
    [[ "$reattached" == 1 ]] && break
done
echo "user with SHOW NAMED COLLECTIONS SECRETS, reattached: $reattached"
$CLICKHOUSE_CLIENT -q "SELECT * FROM t"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE t;
    DROP USER $user;
"
