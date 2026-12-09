#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A client option `max_threads=auto` reaches the server as the number of threads. It must leave the setting automatic,
# not replace it by a fixed number, while an explicit value equal to the current one is still marked as changed.
for name in max_threads max_insert_threads max_final_threads; do
    $CLICKHOUSE_CLIENT "--$name=auto" -q "SELECT '$name', startsWith(value, 'auto(') FROM system.settings WHERE name = '$name'"
done
$CLICKHOUSE_CLIENT --max_threads=4 -q "SELECT 'max_threads=4', value, changed FROM system.settings WHERE name = 'max_threads'"
$CLICKHOUSE_CLIENT --group_by_overflow_mode=throw -q "SELECT 'group_by_overflow_mode', value, changed FROM system.settings WHERE name = 'group_by_overflow_mode'"

# A fixed number equal to the automatic one is still a fixed number.
threads=$($CLICKHOUSE_CLIENT -q "SELECT extract(value, '[0-9]+') FROM system.settings WHERE name = 'max_threads'")
$CLICKHOUSE_CLIENT "--max_threads=$threads" -q "SELECT 'max_threads=N', value = '$threads', changed FROM system.settings WHERE name = 'max_threads'"

# The same over HTTP in a session that has set `max_threads` already: an equal number of threads in the other mode
# is still a change, in both directions.
SESSION_URL="${CLICKHOUSE_URL}&session_id=${CLICKHOUSE_DATABASE}_05979"
${CLICKHOUSE_CURL} -sS "${SESSION_URL}" --data-binary "SET max_threads = 0"
${CLICKHOUSE_CURL} -sS "${SESSION_URL}&max_threads=$threads" --data-binary "SELECT 'session auto, then N', value = '$threads' FROM system.settings WHERE name = 'max_threads'"
${CLICKHOUSE_CURL} -sS "${SESSION_URL}" --data-binary "SET max_threads = $threads"
${CLICKHOUSE_CURL} -sS "${SESSION_URL}&max_threads=auto" --data-binary "SELECT 'session N, then auto', startsWith(value, 'auto(') FROM system.settings WHERE name = 'max_threads'"

# A view with `SQL SECURITY DEFINER` runs with the settings of the query, `auto` included.
$CLICKHOUSE_CLIENT -q "
    CREATE VIEW v_05979 SQL SECURITY DEFINER AS SELECT startsWith(value, 'auto(') AS auto FROM system.settings WHERE name = 'max_threads';
    SELECT 'definer view', auto FROM v_05979 SETTINGS max_threads = 'auto';
    SELECT 'definer view, N', auto FROM v_05979 SETTINGS max_threads = $threads;
    DROP VIEW v_05979;
"

# `clickhouse-local` applies the settings of the session to the next query the same way.
$CLICKHOUSE_LOCAL -q "SET max_threads = 'auto'; SELECT 'local session', startsWith(value, 'auto(') FROM system.settings WHERE name = 'max_threads'"

# A reset of an automatic value to the automatic default changes nothing, so `readonly` allows it.
# `readonly` is a client option: after a `SET readonly`, the client options sent again with each query would be rejected.
$CLICKHOUSE_CLIENT --max_threads=auto --readonly=1 -q "
    SET max_threads = DEFAULT;
    SELECT 'readonly reset', startsWith(value, 'auto(') FROM system.settings WHERE name = 'max_threads';
"

# The same in the `SETTINGS` clause of a query, where a constraint clamps a change: the reset is not clamped to a fixed number.
USER_NAME="user_05979_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS $USER_NAME; CREATE USER $USER_NAME SETTINGS max_threads MAX 1; GRANT SELECT ON system.settings TO $USER_NAME"
$CLICKHOUSE_CLIENT --user "$USER_NAME" --max_threads=auto -q "
    SELECT 'clamped reset', startsWith(value, 'auto(') FROM system.settings WHERE name = 'max_threads' SETTINGS max_threads = DEFAULT;
    SELECT 'clamped reset, subquery', * FROM (SELECT startsWith(value, 'auto(') FROM system.settings WHERE name = 'max_threads' SETTINGS max_threads = DEFAULT);
"
$CLICKHOUSE_CLIENT -q "DROP USER $USER_NAME"

# A user whose `max_threads` is read-only cannot switch it from `auto` to the same fixed number, and can still pass `auto`.
$CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS $USER_NAME; CREATE USER $USER_NAME SETTINGS max_threads READONLY; GRANT SELECT ON system.settings TO $USER_NAME"
$CLICKHOUSE_CLIENT --user "$USER_NAME" "--max_threads=$threads" -q "SELECT value FROM system.settings WHERE name = 'max_threads'" 2>&1 | grep -o -m1 'SETTING_CONSTRAINT_VIOLATION'
$CLICKHOUSE_CLIENT --user "$USER_NAME" --max_threads=auto -q "SELECT 'readonly constraint, auto', startsWith(value, 'auto(') FROM system.settings WHERE name = 'max_threads'"
$CLICKHOUSE_CLIENT -q "DROP USER $USER_NAME"
