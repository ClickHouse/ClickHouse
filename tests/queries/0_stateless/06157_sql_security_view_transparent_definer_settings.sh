#!/usr/bin/env bash

# A `SQL SECURITY DEFINER` view that hides rows is read as before 26.10 when `sql_security_view_isolation` is `transparent`
# in the settings of its definer. The value comes from a `compatibility` before 26.10 wherever the definer gets it from:
# a settings profile, a default role, or its own settings, and it follows `ALTER USER`. A value set explicitly wins over
# `compatibility`, so `key_lookup` keeps the view sealed with its key conditions only.
# The views named `s_*` return the value of `sql_security_view_isolation` their query runs with.
# The table has 100 rows in granules of one row, so a query that reads a whole view exceeds `max_rows_to_read`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db=${CLICKHOUSE_DATABASE}
user="user06157_${db}"
profile="profile06157_${db}"
role="role06157_${db}"
definer_profile="definer_profile06157_${db}"
definer_role="definer_role06157_${db}"
definer_key_lookup="definer_key_lookup06157_${db}"
definer_alter="definer_alter06157_${db}"

${CLICKHOUSE_CLIENT} <<EOSQL
DROP USER IF EXISTS $user, $definer_profile, $definer_role, $definer_key_lookup, $definer_alter;
DROP ROLE IF EXISTS $role;
DROP SETTINGS PROFILE IF EXISTS $profile;
CREATE SETTINGS PROFILE $profile SETTINGS compatibility = '26.8';
CREATE ROLE $role SETTINGS compatibility = '26.8';
CREATE USER $user;
CREATE USER $definer_profile SETTINGS PROFILE $profile;
CREATE USER $definer_role;
GRANT $role TO $definer_role;
CREATE USER $definer_key_lookup SETTINGS compatibility = '26.8', sql_security_view_isolation = 'key_lookup';
CREATE USER $definer_alter;

CREATE TABLE $db.data (tenant String, id UInt32, owner String, payload String)
    ENGINE = MergeTree ORDER BY (tenant, id) SETTINGS index_granularity = 1;
INSERT INTO $db.data SELECT
    concat('t', toString(intDiv(number, 2) % 5)), intDiv(number, 10), if(intDiv(number, 10) % 2 = 0, 'alice', 'bob'), toString(number)
FROM numbers(100);
GRANT SELECT ON $db.data TO $definer_profile, $definer_role, $definer_key_lookup, $definer_alter;

CREATE VIEW $db.v_profile DEFINER = $definer_profile SQL SECURITY DEFINER AS SELECT tenant, id, payload FROM $db.data WHERE owner = 'alice';
CREATE VIEW $db.s_profile DEFINER = $definer_profile SQL SECURITY DEFINER AS SELECT getSetting('sql_security_view_isolation') AS isolation;
CREATE VIEW $db.v_role DEFINER = $definer_role SQL SECURITY DEFINER AS SELECT tenant, id, payload FROM $db.data WHERE owner = 'alice';
CREATE VIEW $db.s_role DEFINER = $definer_role SQL SECURITY DEFINER AS SELECT getSetting('sql_security_view_isolation') AS isolation;
CREATE VIEW $db.v_key_lookup DEFINER = $definer_key_lookup SQL SECURITY DEFINER AS SELECT tenant, id, payload FROM $db.data WHERE owner = 'alice';
CREATE VIEW $db.s_key_lookup DEFINER = $definer_key_lookup SQL SECURITY DEFINER AS SELECT getSetting('sql_security_view_isolation') AS isolation;
CREATE VIEW $db.v_alter DEFINER = $definer_alter SQL SECURITY DEFINER AS SELECT tenant, id, payload FROM $db.data WHERE owner = 'alice';
CREATE VIEW $db.s_alter DEFINER = $definer_alter SQL SECURITY DEFINER AS SELECT getSetting('sql_security_view_isolation') AS isolation;

GRANT SELECT ON $db.v_profile, SELECT ON $db.s_profile, SELECT ON $db.v_role, SELECT ON $db.s_role,
    SELECT ON $db.v_key_lookup, SELECT ON $db.s_key_lookup, SELECT ON $db.v_alter, SELECT ON $db.s_alter TO $user;
EOSQL

${CLICKHOUSE_CLIENT} --user "$user" <<EOSQL
SET max_rows_to_read = 50, read_overflow_mode = 'throw';

SELECT '--- compatibility in a settings profile of the definer';
SELECT isolation FROM $db.s_profile;
SELECT count() FROM $db.v_profile WHERE tenant = 't1' AND id = 4;
SELECT '--- compatibility in a default role of the definer';
SELECT isolation FROM $db.s_role;
SELECT count() FROM $db.v_role WHERE tenant = 't1' AND id = 4;

SELECT '--- a range condition on the key reaches into a transparent view';
SELECT count() FROM $db.v_profile WHERE tenant >= 't4';
SELECT '--- key_lookup of the definer wins over its compatibility: only the key lookups reach into the view';
SELECT isolation FROM $db.s_key_lookup;
SELECT count() FROM $db.v_key_lookup WHERE tenant = 't1' AND id = 4;
SELECT count() FROM $db.v_key_lookup WHERE tenant >= 't4'; -- { serverError TOO_MANY_ROWS }
EOSQL

# Changes the settings of the definer, then reads its views as another user in a new session.
alter_and_read()
{
    echo "--- ALTER USER definer SETTINGS $1"
    ${CLICKHOUSE_CLIENT} --query "ALTER USER $definer_alter SETTINGS $1"
    ${CLICKHOUSE_CLIENT} --user "$user" --query "SELECT isolation FROM $db.s_alter"
    ${CLICKHOUSE_CLIENT} --user "$user" --max_rows_to_read 50 --read_overflow_mode throw \
        --query "SELECT count() FROM $db.v_alter WHERE tenant = 't1' AND id = 4" 2>&1 | grep -o -m1 'TOO_MANY_ROWS\|^[0-9][0-9]*$'
}

echo '--- the definer has no settings yet'
${CLICKHOUSE_CLIENT} --user "$user" --query "SELECT isolation FROM $db.s_alter"
alter_and_read "compatibility = '26.9'"
alter_and_read "compatibility = '26.10'"
alter_and_read "sql_security_view_isolation = 'transparent'"
alter_and_read "compatibility = '26.8', sql_security_view_isolation = 'opaque'"
alter_and_read "compatibility = '26.8'"
alter_and_read "NONE"

# A user cannot be dropped while it is the definer of a view.
${CLICKHOUSE_CLIENT} <<EOSQL
DROP VIEW $db.v_profile, $db.s_profile, $db.v_role, $db.s_role, $db.v_key_lookup, $db.s_key_lookup, $db.v_alter, $db.s_alter;
DROP USER $user, $definer_profile, $definer_role, $definer_key_lookup, $definer_alter;
DROP ROLE $role;
DROP SETTINGS PROFILE $profile;
EOSQL
