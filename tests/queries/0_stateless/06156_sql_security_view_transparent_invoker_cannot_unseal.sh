#!/usr/bin/env bash

# Only the settings of the definer decide if a `SQL SECURITY DEFINER` view that hides rows is sealed: with
# `sql_security_view_isolation = 'transparent'`, which a `compatibility` before 26.10 selects, it is not.
# A user who reads the view must not be able to select `transparent` for it by any route: the settings of a query,
# of a session, of the user or of a settings profile, a query sent to another server, or another view around it.
# The reader cannot seal a view of a definer with an older `compatibility` either.
# The views named `s*` return the value of `sql_security_view_isolation` their query runs with.
# The table has 100 rows in granules of one row, so a query that reads a whole view exceeds `max_rows_to_read`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db=${CLICKHOUSE_DATABASE}
user="user06156_${db}"
user_old="user_old06156_${db}"
user_profile="user_profile06156_${db}"
profile="profile06156_${db}"
definer="definer06156_${db}"
definer_old="definer_old06156_${db}"

${CLICKHOUSE_CLIENT} <<EOSQL
DROP USER IF EXISTS $user, $user_old, $user_profile, $definer, $definer_old;
DROP SETTINGS PROFILE IF EXISTS $profile;
CREATE SETTINGS PROFILE $profile SETTINGS compatibility = '26.8', sql_security_view_isolation = 'transparent';
CREATE USER $user;
CREATE USER $user_old SETTINGS compatibility = '26.8';
CREATE USER $user_profile SETTINGS PROFILE $profile;
CREATE USER $definer;
CREATE USER $definer_old SETTINGS compatibility = '26.8';

CREATE TABLE $db.data (tenant String, id UInt32, owner String, payload String)
    ENGINE = MergeTree ORDER BY (tenant, id) SETTINGS index_granularity = 1;
INSERT INTO $db.data SELECT
    concat('t', toString(intDiv(number, 2) % 5)), intDiv(number, 10), if(intDiv(number, 10) % 2 = 0, 'alice', 'bob'), toString(number)
FROM numbers(100);
GRANT SELECT ON $db.data TO $definer, $definer_old;

CREATE VIEW $db.v DEFINER = $definer SQL SECURITY DEFINER AS SELECT tenant, id, payload FROM $db.data WHERE owner = 'alice';
CREATE VIEW $db.s DEFINER = $definer SQL SECURITY DEFINER AS SELECT getSetting('sql_security_view_isolation') AS isolation;
CREATE VIEW $db.v_old DEFINER = $definer_old SQL SECURITY DEFINER AS SELECT tenant, id, payload FROM $db.data WHERE owner = 'alice';
CREATE VIEW $db.s_old DEFINER = $definer_old SQL SECURITY DEFINER AS SELECT getSetting('sql_security_view_isolation') AS isolation;
GRANT SELECT ON $db.v, SELECT ON $db.s TO $definer_old;
GRANT SELECT ON $db.v_old, SELECT ON $db.s_old TO $definer;

-- A view of a definer with an older compatibility around a view of a definer without it, and the other way around.
CREATE VIEW $db.v_old_over_new DEFINER = $definer_old SQL SECURITY DEFINER AS SELECT tenant, id, payload FROM $db.v;
CREATE VIEW $db.s_old_over_new DEFINER = $definer_old SQL SECURITY DEFINER AS
    SELECT getSetting('sql_security_view_isolation') AS outer_isolation, isolation AS inner_isolation FROM $db.s;
CREATE VIEW $db.v_new_over_old DEFINER = $definer SQL SECURITY DEFINER AS SELECT tenant, id, payload FROM $db.v_old;
CREATE VIEW $db.s_new_over_old DEFINER = $definer SQL SECURITY DEFINER AS
    SELECT getSetting('sql_security_view_isolation') AS outer_isolation, isolation AS inner_isolation FROM $db.s_old;

GRANT SELECT ON $db.v, SELECT ON $db.s, SELECT ON $db.v_old, SELECT ON $db.s_old,
    SELECT ON $db.v_old_over_new, SELECT ON $db.s_old_over_new, SELECT ON $db.v_new_over_old, SELECT ON $db.s_new_over_old
    TO $user, $user_old, $user_profile;
EOSQL

echo '--- the settings of a query'
${CLICKHOUSE_CLIENT} --user "$user" <<EOSQL
SET max_rows_to_read = 50, read_overflow_mode = 'throw';
SELECT isolation FROM $db.s;
SELECT isolation FROM $db.s SETTINGS compatibility = '26.8';
SELECT isolation FROM $db.s SETTINGS sql_security_view_isolation = 'transparent';
SELECT isolation FROM $db.s SETTINGS compatibility = '26.8', sql_security_view_isolation = 'transparent';
SELECT count() FROM $db.v WHERE tenant = 't1' AND id = 4 SETTINGS compatibility = '26.8', sql_security_view_isolation = 'transparent'; -- { serverError TOO_MANY_ROWS }
EOSQL

echo '--- the settings of a session'
${CLICKHOUSE_CLIENT} --user "$user" <<EOSQL
SET max_rows_to_read = 50, read_overflow_mode = 'throw';
SET compatibility = '26.8';
SELECT getSetting('sql_security_view_isolation');
SELECT isolation FROM $db.s;
SELECT count() FROM $db.v WHERE tenant = 't1' AND id = 4; -- { serverError TOO_MANY_ROWS }
SET compatibility = '';
SET sql_security_view_isolation = 'transparent';
SELECT getSetting('sql_security_view_isolation');
SELECT isolation FROM $db.s;
SELECT count() FROM $db.v WHERE tenant = 't1' AND id = 4; -- { serverError TOO_MANY_ROWS }
EOSQL

echo '--- the settings of the user'
${CLICKHOUSE_CLIENT} --user "$user_old" <<EOSQL
SET max_rows_to_read = 50, read_overflow_mode = 'throw';
SELECT getSetting('compatibility'), getSetting('sql_security_view_isolation');
SELECT isolation FROM $db.s;
SELECT count() FROM $db.v WHERE tenant = 't1' AND id = 4; -- { serverError TOO_MANY_ROWS }
EOSQL

echo '--- a settings profile of the user'
${CLICKHOUSE_CLIENT} --user "$user_profile" <<EOSQL
SET max_rows_to_read = 50, read_overflow_mode = 'throw';
SELECT getSetting('compatibility'), getSetting('sql_security_view_isolation');
SELECT isolation FROM $db.s;
SELECT count() FROM $db.v WHERE tenant = 't1' AND id = 4; -- { serverError TOO_MANY_ROWS }
EOSQL

echo '--- a query sent to another server'
${CLICKHOUSE_CLIENT} <<EOSQL
SELECT isolation FROM remote('127.0.0.2', '$db', 's') SETTINGS compatibility = '26.8';
SELECT isolation FROM remote('127.0.0.2', '$db', 's') SETTINGS sql_security_view_isolation = 'transparent';
EOSQL

echo '--- the reader cannot seal a view of a definer with an older compatibility either'
${CLICKHOUSE_CLIENT} --user "$user" <<EOSQL
SET max_rows_to_read = 50, read_overflow_mode = 'throw';
SELECT isolation FROM $db.s_old;
SELECT isolation FROM $db.s_old SETTINGS compatibility = '26.12';
SELECT isolation FROM $db.s_old SETTINGS sql_security_view_isolation = 'opaque';
SELECT count() FROM $db.v_old WHERE tenant = 't1' AND id = 4 SETTINGS compatibility = '26.12', sql_security_view_isolation = 'opaque';
EOSQL
${CLICKHOUSE_CLIENT} --query "SELECT isolation FROM remote('127.0.0.2', '$db', 's_old') SETTINGS compatibility = '26.12'"

echo '--- a view inside a view keeps the value of its own definer'
${CLICKHOUSE_CLIENT} --user "$user" <<EOSQL
SET max_rows_to_read = 50, read_overflow_mode = 'throw';
SELECT outer_isolation, inner_isolation FROM $db.s_old_over_new;
SELECT outer_isolation, inner_isolation FROM $db.s_new_over_old;
SELECT count() FROM $db.v_old_over_new WHERE tenant = 't1' AND id = 4; -- { serverError TOO_MANY_ROWS }
SELECT count() FROM $db.v_new_over_old WHERE tenant = 't1' AND id = 4; -- { serverError TOO_MANY_ROWS }
EOSQL

# A user cannot be dropped while it is the definer of a view.
${CLICKHOUSE_CLIENT} <<EOSQL
DROP VIEW $db.v_old_over_new, $db.s_old_over_new, $db.v_new_over_old, $db.s_new_over_old, $db.v, $db.s, $db.v_old, $db.s_old;
DROP USER $user, $user_old, $user_profile, $definer, $definer_old;
DROP SETTINGS PROFILE $profile;
EOSQL
