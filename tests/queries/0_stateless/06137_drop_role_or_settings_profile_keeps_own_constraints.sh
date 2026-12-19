#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A user defined by SQL cannot `DROP ROLE` or `DROP SETTINGS PROFILE`, or replace a role, a settings profile or itself
# with `CREATE ... OR REPLACE`, when that changes, for its own new sessions, a setting it is constrained on, wherever
# the constraint reaches it from. Every client call is a new session.

s="_${CLICKHOUSE_TEST_UNIQUE_NAME}"

users="henry$s, bob$s, iris$s, jane$s, kate$s, leo$s, nina$s, pat$s, olga$s, vera$s, walt$s, admin$s"
roles="r_iris$s, r_outer$s, r_inner$s, r_pat$s"
profiles="p_henry$s, p_free$s, p_bob$s, p_iris$s, p_to$s, p_kate_max$s, p_kate_min$s, p_leo_bound$s, p_leo_val$s"
profiles+=", p_nina_compat$s, p_nina_bound$s, p_pat$s, p_olga$s, p_default$s, p_vera$s, p_new$s"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "
        DROP USER IF EXISTS ${users};
        DROP ROLE IF EXISTS ${roles};
        DROP SETTINGS PROFILE IF EXISTS ${profiles};
    "
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m -q "
    CREATE USER ${users} IDENTIFIED WITH no_password;

    CREATE SETTINGS PROFILE p_henry$s SETTINGS max_query_size = 1000 MAX 1000 TO henry$s;
    ALTER USER henry$s SETTINGS PROFILE 'p_henry$s';
    CREATE SETTINGS PROFILE p_free$s SETTINGS max_threads = 2 TO henry$s;
    CREATE SETTINGS PROFILE p_bob$s SETTINGS max_query_size = 500 MAX 500 TO bob$s;
    GRANT CREATE SETTINGS PROFILE, DROP SETTINGS PROFILE, CLUSTER ON *.* TO henry$s;

    CREATE SETTINGS PROFILE p_iris$s SETTINGS max_query_size = 1000 MAX 1000;
    CREATE ROLE r_iris$s SETTINGS PROFILE 'p_iris$s';
    GRANT r_iris$s TO iris$s;
    GRANT DROP ROLE ON r_iris$s TO iris$s;
    GRANT CREATE ROLE ON r_iris$s TO iris$s;
    GRANT DROP SETTINGS PROFILE ON *.* TO iris$s;

    CREATE ROLE r_outer$s, r_inner$s;
    GRANT r_inner$s TO r_outer$s;
    GRANT r_outer$s TO jane$s;
    CREATE SETTINGS PROFILE p_to$s SETTINGS max_query_size = 1000 MAX 1000 TO r_inner$s;
    GRANT DROP ROLE ON *.* TO jane$s;
    GRANT CREATE ROLE ON *.* TO jane$s;

    CREATE SETTINGS PROFILE p_kate_max$s SETTINGS max_query_size MAX 1000;
    CREATE SETTINGS PROFILE p_kate_min$s SETTINGS max_query_size MIN 1;
    ALTER USER kate$s SETTINGS PROFILE 'p_kate_max$s', PROFILE 'p_kate_min$s';
    GRANT DROP SETTINGS PROFILE ON *.* TO kate$s;

    CREATE SETTINGS PROFILE p_leo_bound$s SETTINGS max_query_size MAX 1000;
    CREATE SETTINGS PROFILE p_leo_val$s SETTINGS max_query_size = 900;
    ALTER USER leo$s SETTINGS PROFILE 'p_leo_bound$s', PROFILE 'p_leo_val$s';
    GRANT DROP SETTINGS PROFILE ON *.* TO leo$s;

    CREATE SETTINGS PROFILE p_nina_compat$s SETTINGS compatibility = '26.8';
    CREATE SETTINGS PROFILE p_nina_bound$s SETTINGS network_zstd_compression_level MIN 1 MAX 3;
    ALTER USER nina$s SETTINGS PROFILE 'p_nina_compat$s', PROFILE 'p_nina_bound$s';
    GRANT DROP SETTINGS PROFILE ON *.* TO nina$s;

    CREATE SETTINGS PROFILE p_pat$s SETTINGS merge_tree_parts_to_delay_insert = 150 MAX 500 TO pat$s;
    CREATE ROLE r_pat$s SETTINGS merge_tree_parts_to_delay_insert = '150' MAX 500;
    GRANT r_pat$s TO pat$s;
    GRANT DROP ROLE ON r_pat$s TO pat$s;

    CREATE SETTINGS PROFILE p_olga$s SETTINGS custom_drop_keeps_constraints$s = 1 CONST TO olga$s;
    GRANT DROP SETTINGS PROFILE ON *.* TO olga$s;

    CREATE SETTINGS PROFILE p_vera$s SETTINGS max_query_size = 1000 MAX 1000 TO vera$s;
    GRANT CREATE USER, DROP USER ON vera$s TO vera$s;
    GRANT CREATE USER, DROP USER ON walt$s TO walt$s;

    GRANT ACCESS MANAGEMENT ON *.* TO admin$s;
"

# `$1` is the user, `$2` the statement. Prints `ok`, `refused` for a settings constraint violation, or the error.
function run_as()
{
    local user=$1 query=$2 output
    echo -n "${user}: ${query//$s/}: "
    if output=$(${CLICKHOUSE_CLIENT} --user "${user}$s" -q "${query}" 2>&1); then
        echo "ok"
    elif grep -q -F "SETTING_CONSTRAINT_VIOLATION" <<< "${output}"; then
        echo "refused"
    else
        echo "${output}" | head -n 1
    fi
}

function setting_of()
{
    echo -n "$1: $2 = "
    ${CLICKHOUSE_CLIENT} --user "$1$s" -q "SELECT getSetting('$2')"
}

# The profile assigned to the user, also by a multi-name or `ON CLUSTER` drop, or by replacing it; a refused drop drops
# nothing.
run_as henry "DROP SETTINGS PROFILE p_henry$s"
run_as henry "DROP SETTINGS PROFILE p_free$s, p_henry$s"
${CLICKHOUSE_CLIENT} -q "SELECT 'p_free exists', count() FROM system.settings_profiles WHERE name = 'p_free$s'"
run_as henry "DROP SETTINGS PROFILE p_henry$s ON CLUSTER test_shard_localhost"
run_as henry "CREATE SETTINGS PROFILE OR REPLACE p_henry$s SETTINGS max_query_size = 1000 MAX 1000"
run_as henry "CREATE SETTINGS PROFILE OR REPLACE p_henry$s ON CLUSTER test_shard_localhost SETTINGS max_query_size = 1000 MAX 1000"
setting_of henry max_query_size
run_as henry "SELECT 1 SETTINGS max_query_size = 2000 FORMAT Null"
# Drops which change nothing the user is constrained on, or only another user's constraint.
run_as henry "DROP SETTINGS PROFILE IF EXISTS p_absent$s"
run_as henry "CREATE SETTINGS PROFILE OR REPLACE p_bob$s SETTINGS max_query_size = 500 MAX 500 TO bob$s"
run_as henry "CREATE SETTINGS PROFILE OR REPLACE p_new$s SETTINGS max_threads = 3"
run_as henry "DROP SETTINGS PROFILE p_free$s"
run_as henry "DROP SETTINGS PROFILE p_bob$s"

# The profile of a role the user has, also by replacing the role.
run_as iris "DROP ROLE r_iris$s"
run_as iris "DROP SETTINGS PROFILE p_iris$s"
run_as iris "CREATE ROLE OR REPLACE r_iris$s SETTINGS PROFILE 'p_iris$s'"
setting_of iris max_query_size
run_as iris "SELECT 1 SETTINGS max_query_size = 2000 FORMAT Null"

# A profile `TO` a role granted to a role of the user, also by replacing that role.
run_as jane "DROP ROLE r_outer$s"
run_as jane "DROP ROLE r_inner$s"
run_as jane "CREATE ROLE OR REPLACE r_inner$s"
setting_of jane max_query_size

# A user replacing itself: the replacement gets a new id, which the profile's `TO` clause does not name.
run_as vera "CREATE USER OR REPLACE vera$s IDENTIFIED WITH no_password"
setting_of vera max_query_size
run_as walt "CREATE USER OR REPLACE walt$s IDENTIFIED WITH no_password"

# `MAX` and `MIN` from two profiles: a login keeps both bounds.
run_as kate "SELECT 1 SETTINGS max_query_size = 2000 FORMAT Null"
run_as kate "DROP SETTINGS PROFILE p_kate_max$s"
run_as kate "SELECT 1 SETTINGS max_query_size = 2000 FORMAT Null"

# The bound stays, but the value the user gets would change.
setting_of leo max_query_size
run_as leo "DROP SETTINGS PROFILE p_leo_val$s"
setting_of leo max_query_size

# The bound stays, but the value `compatibility` gives the setting would change.
setting_of nina network_zstd_compression_level
run_as nina "DROP SETTINGS PROFILE p_nina_compat$s"
setting_of nina network_zstd_compression_level

# The value stays: the role writes it as a string, the profile as a number.
run_as pat "DROP ROLE r_pat$s"
setting_of pat merge_tree_parts_to_delay_insert

# A user without constraints, and a SQL-defined and a config-defined user both bound by a `CONST` custom setting.
run_as admin "CREATE ROLE OR REPLACE r_inner$s"
run_as admin "DROP ROLE r_iris$s, r_outer$s, r_inner$s"
run_as admin "DROP SETTINGS PROFILE p_iris$s, p_to$s, p_kate_max$s, p_leo_val$s"
run_as olga "DROP SETTINGS PROFILE p_olga$s"
${CLICKHOUSE_CLIENT} -q "CREATE SETTINGS PROFILE p_default$s SETTINGS custom_drop_keeps_constraints$s CONST TO default"
${CLICKHOUSE_CLIENT} -q "DROP SETTINGS PROFILE p_default$s" && echo "default: DROP SETTINGS PROFILE p_default: ok"
