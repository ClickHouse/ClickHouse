#!/usr/bin/env bash

# A user for whom a row policy restricts the rows of a table is not allowed to rename the table. Row policies are
# for the rows of tables, so `RENAME DICTIONARY` and `EXCHANGE DICTIONARIES` do not look at the row policies
# that are defined for the name of a dictionary. These statements rename only dictionaries: for a table they are refused,
# so they are not a way to rename a table. `RENAME TABLE` and `EXCHANGE TABLES` move a dictionary too, and do the same for it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
user="u_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "
        DROP ROW POLICY IF EXISTS policy_${db} ON ${db}.dict, policy_${db} ON ${db}.dict_swap, policy_${db} ON ${db}.restricted;
        DROP USER IF EXISTS ${user};
    "
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE src (id UInt64, value String) ENGINE = MergeTree ORDER BY id;
    INSERT INTO src VALUES (1, 'a'), (2, 'b');
    CREATE DICTIONARY dict (id UInt64, value String) PRIMARY KEY id
        SOURCE(CLICKHOUSE(TABLE 'src' DB '${db}')) LAYOUT(FLAT()) LIFETIME(0);
    CREATE DICTIONARY dict_swap (id UInt64, value String) PRIMARY KEY id
        SOURCE(CLICKHOUSE(TABLE 'src' DB '${db}')) LAYOUT(FLAT()) LIFETIME(0);

    CREATE TABLE restricted (id UInt64, value String) ENGINE = MergeTree ORDER BY id;

    CREATE USER ${user} IDENTIFIED WITH no_password;

    -- What a rename needs, and nothing about the row policies.
    GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE, CREATE DICTIONARY, DROP DICTIONARY ON ${db}.* TO ${user};

    CREATE ROW POLICY policy_${db} ON ${db}.dict, policy_${db} ON ${db}.dict_swap, policy_${db} ON ${db}.restricted
        USING id = 1 TO ${user};
"

# Prints the name of the error, if any.
function run_as_user()
{
    $CLICKHOUSE_CLIENT --user "${user}" -q "$1" 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

function show_tables()
{
    $CLICKHOUSE_CLIENT -q "SELECT name, engine FROM system.tables WHERE database = currentDatabase() AND name != 'src' ORDER BY name"
}

echo "--- a dictionary is renamed and exchanged"
run_as_user "RENAME DICTIONARY dict TO dict_renamed"
run_as_user "EXCHANGE DICTIONARIES dict_renamed AND dict_swap"
show_tables

echo "--- a table is not renamed by the statement for dictionaries"
run_as_user "RENAME DICTIONARY restricted TO restricted_renamed"
run_as_user "EXCHANGE DICTIONARIES restricted AND dict_swap"
run_as_user "EXCHANGE DICTIONARIES dict_swap AND restricted"
run_as_user "RENAME TABLE restricted TO restricted_renamed"
show_tables

echo "--- a dictionary is renamed and exchanged by the statement for tables too"
run_as_user "RENAME TABLE dict_swap TO dict"
run_as_user "EXCHANGE TABLES dict AND dict_renamed"
run_as_user "EXCHANGE TABLES dict AND restricted"
show_tables
