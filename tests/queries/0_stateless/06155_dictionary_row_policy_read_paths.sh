#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A row policy on a dictionary must not be bypassed by reading the dictionary through the `dictionary`
# table function, a `Dictionary` table or a `Dictionary` database.

user_name="${CLICKHOUSE_DATABASE}_u"
user2_name="${CLICKHOUSE_DATABASE}_u2"
user3_name="${CLICKHOUSE_DATABASE}_u3"
dicts_db="${CLICKHOUSE_DATABASE}_dicts"

$CLICKHOUSE_CLIENT -q "
DROP USER IF EXISTS $user_name, $user2_name, $user3_name;
DROP DATABASE IF EXISTS $dicts_db;

CREATE TABLE src (id UInt64, tenant String, secret String) ENGINE = Memory;
INSERT INTO src VALUES (1, 'A', 'visible'), (2, 'B', 'HIDDEN');
CREATE DICTIONARY d (id UInt64, tenant String, secret String) PRIMARY KEY id
    SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(FLAT()) LIFETIME(0);

CREATE USER $user_name IDENTIFIED WITH plaintext_password BY 'password';
GRANT SELECT, dictGet ON $CLICKHOUSE_DATABASE.d TO $user_name;
GRANT CREATE TEMPORARY TABLE ON *.* TO $user_name;
GRANT REMOTE ON *.* TO $user_name;
GRANT SHOW COLUMNS ON system.one TO $user_name;
CREATE USER $user2_name IDENTIFIED WITH plaintext_password BY 'password';
GRANT dictGet ON $CLICKHOUSE_DATABASE.d TO $user2_name;
GRANT CREATE TEMPORARY TABLE ON *.* TO $user2_name;
CREATE USER $user3_name IDENTIFIED WITH plaintext_password BY 'password';
GRANT dictGet ON $CLICKHOUSE_DATABASE.d TO $user3_name;
GRANT CREATE TEMPORARY TABLE ON *.* TO $user3_name;
GRANT REMOTE ON *.* TO $user3_name;
GRANT SHOW COLUMNS ON system.one TO $user3_name;
CREATE ROW POLICY rp ON $CLICKHOUSE_DATABASE.d FOR SELECT USING tenant = 'A' TO $user_name, $user3_name;
CREATE ROW POLICY rp_others ON $CLICKHOUSE_DATABASE.d FOR SELECT USING 1 TO ALL EXCEPT $user_name, $user2_name, $user3_name;
CREATE DICTIONARY d_plain (id UInt64, tenant String, secret String) PRIMARY KEY id
    SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(FLAT()) LIFETIME(0);

CREATE TABLE t_custom (id UInt64, tenant String, secret String) ENGINE = Dictionary(d);
CREATE TABLE t_alias (id UInt64, tenant String ALIAS 'A', secret String) ENGINE = Dictionary(d);
CREATE TABLE t_as AS dictionary('$CLICKHOUSE_DATABASE.d');
CREATE DATABASE $dicts_db ENGINE = Dictionary;
GRANT SELECT ON $CLICKHOUSE_DATABASE.t_custom TO $user_name;
GRANT SELECT ON $CLICKHOUSE_DATABASE.t_alias TO $user_name;
GRANT SELECT ON $CLICKHOUSE_DATABASE.t_as TO $user_name;
GRANT SELECT ON $dicts_db.* TO $user_name;
"

# An Atomic database names the table of the dictionary in a `Dictionary` database by its UUID.
dict_table_in_dicts_db=$($CLICKHOUSE_CLIENT -q "
SELECT if(uuid = toUUID('00000000-0000-0000-0000-000000000000'), database || '.' || name, toString(uuid))
FROM system.dictionaries WHERE database = currentDatabase() AND name = 'd'")

function run_as()
{
    local output
    local -a auth=()
    [ -n "$1" ] && auth=(--user "$1" --password "password")
    if output=$($CLICKHOUSE_CLIENT "${auth[@]}" -q "$2" 2>&1); then
        echo "$output"
    elif echo "$output" | grep -q "because a row policy is applied on it"; then
        echo "ACCESS_DENIED"
    else
        echo "$output"
    fi
}

echo "-- the policy is applied to the table of the dictionary"
run_as "$user_name" "SELECT id, tenant, secret FROM d ORDER BY id"

echo "-- other reads are refused"
run_as "$user_name" "SELECT id, tenant, secret FROM dictionary('d') ORDER BY id"
run_as "$user_name" "SELECT id, tenant, secret FROM dictionary('$CLICKHOUSE_DATABASE.d') ORDER BY id"
run_as "$user_name" "SELECT id, tenant, secret FROM t_custom ORDER BY id"
run_as "$user_name" "SELECT id, tenant, secret FROM t_alias ORDER BY id"
run_as "$user_name" "SELECT id, tenant, secret FROM t_as ORDER BY id"
run_as "$user_name" "SELECT id, tenant, secret FROM $dicts_db.\`$dict_table_in_dicts_db\` ORDER BY id"
run_as "$user_name" "SELECT n.number, dd.secret FROM numbers(3) AS n INNER JOIN dictionary('d') AS dd ON n.number = dd.id ORDER BY 1"

echo "-- dictGet applies no row policy, also with optimize_inverse_dictionary_lookup, locally and remotely"
run_as "$user_name" "SELECT count() FROM numbers(3) WHERE dictGet('d', 'tenant', number) LIKE 'B%' SETTINGS optimize_inverse_dictionary_lookup = 0"
run_as "$user_name" "SELECT count() FROM numbers(3) WHERE dictGet('d', 'tenant', number) LIKE 'B%' SETTINGS optimize_inverse_dictionary_lookup = 1"
run_as "$user_name" "SELECT count() > 0 FROM (EXPLAIN QUERY TREE SELECT count() FROM numbers(3) WHERE dictGet('d', 'tenant', number) LIKE 'B%' SETTINGS optimize_inverse_dictionary_lookup = 1) WHERE explain ILIKE '%table_function_name: dictionary%'"
$CLICKHOUSE_CLIENT -q "SELECT count() > 0 FROM (EXPLAIN QUERY TREE SELECT count() FROM numbers(3) WHERE dictGet('d', 'tenant', number) LIKE 'B%' SETTINGS optimize_inverse_dictionary_lookup = 1) WHERE explain ILIKE '%table_function_name: dictionary%'"
$CLICKHOUSE_CLIENT -q "SELECT count() > 0 FROM (EXPLAIN QUERY TREE SELECT count() FROM numbers(3) WHERE dictGet('d_plain', 'tenant', number) LIKE 'B%' SETTINGS optimize_inverse_dictionary_lookup = 1) WHERE explain ILIKE '%table_function_name: dictionary%'"
# The remote queries run as the user they connect as: a connection of the server to itself is refused when it
# authenticates as a user other than the user of the query.
run_as "$user_name" "SELECT count() FROM remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', system.one, '$user_name', 'password') WHERE dictGet('$CLICKHOUSE_DATABASE.d', 'tenant', toUInt64(dummy + 2)) LIKE 'B%' SETTINGS optimize_inverse_dictionary_lookup = 0, prefer_localhost_replica = 0"
run_as "$user_name" "SELECT count() FROM remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', system.one, '$user_name', 'password') WHERE dictGet('$CLICKHOUSE_DATABASE.d', 'tenant', toUInt64(dummy + 2)) LIKE 'B%' SETTINGS optimize_inverse_dictionary_lookup = 1, prefer_localhost_replica = 0"
run_as "$user3_name" "SELECT count() FROM remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', system, one, '$user3_name', 'password') WHERE dictGet('$CLICKHOUSE_DATABASE.d', 'tenant', toUInt64(dummy + 2)) LIKE 'B%' SETTINGS optimize_inverse_dictionary_lookup = 0, prefer_localhost_replica = 0"
run_as "$user3_name" "SELECT count() FROM remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', system, one, '$user3_name', 'password') WHERE dictGet('$CLICKHOUSE_DATABASE.d', 'tenant', toUInt64(dummy + 2)) LIKE 'B%' SETTINGS optimize_inverse_dictionary_lookup = 1, prefer_localhost_replica = 0"
run_as "$user2_name" "SELECT count() FROM numbers(3) WHERE dictGet('d', 'tenant', number) LIKE 'B%' SETTINGS optimize_inverse_dictionary_lookup = 1"

echo "-- a user the policy does not restrict reads as before"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM dictionary('d')"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM t_custom"

echo "-- the access check comes first"
$CLICKHOUSE_CLIENT -q "REVOKE SELECT, dictGet ON $CLICKHOUSE_DATABASE.d FROM $user_name"
output=$($CLICKHOUSE_CLIENT --user "$user_name" --password "password" -q "SELECT * FROM t_custom" 2>&1)
echo "$output" | grep -m1 -c "Not enough privileges"
echo "$output" | grep -m1 -c "row policy"

$CLICKHOUSE_CLIENT -q "
DROP DATABASE $dicts_db;
DROP TABLE t_as;
DROP TABLE t_alias;
DROP TABLE t_custom;
DROP DICTIONARY d;
DROP DICTIONARY d_plain;
DROP TABLE src;
DROP ROW POLICY rp, rp_others ON $CLICKHOUSE_DATABASE.d;
DROP USER $user_name, $user2_name, $user3_name;
"
