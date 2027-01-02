#!/usr/bin/env bash

# Without the right to see a role or a user, a statement that names it fails with the same error whether the name exists or not.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

hidden_role="hidden_role_${CLICKHOUSE_DATABASE}"
hidden_user="hidden_user_${CLICKHOUSE_DATABASE}"
missing="missing_${CLICKHOUSE_DATABASE}"
granted_role="granted_role_${CLICKHOUSE_DATABASE}"
target_user="target_user_${CLICKHOUSE_DATABASE}"
new_user="new_user_${CLICKHOUSE_DATABASE}"

nobody="nobody_${CLICKHOUSE_DATABASE}"
no_grantees="no_grantees_${CLICKHOUSE_DATABASE}"
show_users="show_users_${CLICKHOUSE_DATABASE}"
show_roles="show_roles_${CLICKHOUSE_DATABASE}"
show_both="show_both_${CLICKHOUSE_DATABASE}"
grantor="grantor_${CLICKHOUSE_DATABASE}"
role_admin="role_admin_${CLICKHOUSE_DATABASE}"
create_user="create_user_${CLICKHOUSE_DATABASE}"
create_user_show_roles="create_user_show_roles_${CLICKHOUSE_DATABASE}"
alter_user="alter_user_${CLICKHOUSE_DATABASE}"
limited_none="limited_none_${CLICKHOUSE_DATABASE}"
limited_list="limited_list_${CLICKHOUSE_DATABASE}"
limited_except="limited_except_${CLICKHOUSE_DATABASE}"

all_users="$hidden_user, $target_user, $nobody, $show_users, $show_roles, $show_both, $grantor, $role_admin, $create_user, $create_user_show_roles, $alter_user"
users_with_grantees="$no_grantees, $limited_none, $limited_list, $limited_except"
t="${CLICKHOUSE_DATABASE}.t"

$CLICKHOUSE_CLIENT --query "
DROP USER IF EXISTS $all_users, $users_with_grantees, $new_user;
DROP ROLE IF EXISTS $hidden_role, $granted_role;
CREATE TABLE $t (x UInt8) ENGINE = Memory;
CREATE ROLE $hidden_role, $granted_role;
CREATE USER $all_users;
CREATE USER $no_grantees, $limited_none GRANTEES NONE;
CREATE USER $limited_list GRANTEES $target_user;
CREATE USER $limited_except GRANTEES ANY EXCEPT $target_user;
GRANT $granted_role TO $nobody;
GRANT $hidden_role TO $target_user;
GRANT SHOW USERS ON *.* TO $show_users;
GRANT SHOW ROLES ON *.* TO $show_roles;
GRANT SHOW USERS, SHOW ROLES ON *.* TO $show_both;
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.* TO $grantor, $limited_none, $limited_list, $limited_except WITH GRANT OPTION;
GRANT $granted_role TO $role_admin WITH ADMIN OPTION;
GRANT CREATE USER ON *.* TO $create_user;
GRANT CREATE USER, SHOW ROLES ON *.* TO $create_user_show_roles;
GRANT ALTER USER ON *.* TO $alter_user;
"

# Runs a query as a user, with additional URL parameters.
function run()
{
    local user=$1 query=$2 params=${3:-}
    $CLICKHOUSE_CURL -sS "${CLICKHOUSE_URL}&user=${user}${params}" --data-binary "$query" 2>&1
}

# Prints the name of the error or OK.
function error_name()
{
    grep -oE '\([A-Z_]+\)' <<< "$1" | tail -n1 | tr -d '()' | grep . || echo "OK"
}

function readable()
{
    sed -e "s/$hidden_role/hidden_role/g; s/$hidden_user/hidden_user/g; s/$missing/missing/g; s/$granted_role/granted_role/g; s/$target_user/target_user/g" \
        -e "s/$new_user/new_user/g; s/$nobody/self/g; s/$no_grantees/self/g; s/$role_admin/self/g; s/$show_both/self/g" \
        -e "s/$limited_none/self/g; s/$limited_list/self/g; s/$limited_except/self/g; s/$CLICKHOUSE_DATABASE/db/g" <<< "$1"
}

# Replaces NAME in the query and in the URL parameters with each of the names, and compares the whole messages.
function compare()
{
    local user=$1 query=$2 params=$3
    shift 3
    local first="" message name verdict="same"
    for name in "$@"; do
        message=$(run "$user" "${query//NAME/$name}" "${params//NAME/$name}" | sed "s/$name/NAME/g")
        [ -z "$first" ] && first="${message:-OK}"
        [ "$first" == "${message:-OK}" ] || verdict="DIFFERENT"
    done
    echo "$(readable "$query$params"): $verdict $(error_name "$first")"
}

# Prints what a query returns now, for the names that the user is allowed to see or to use.
function check()
{
    echo "$(readable "$2${3:-}"): $(error_name "$(run "$@")")"
}

# Prints the whole message without the version. The test runner does not allow the word `Exception` in the output.
function message()
{
    echo "$(readable "$2"): $(readable "$(run "$@" | sed 's/DB::Exception: //; s/ (version .*//')")"
}

echo "--- no rights"
compare "$nobody" "SET ROLE NAME" "" "$hidden_role" "$missing"
compare "$nobody" "SET ROLE $granted_role, NAME" "" "$hidden_role" "$missing"
compare "$nobody" "SET ROLE ALL EXCEPT NAME" "" "$hidden_role" "$missing"
compare "$nobody" "SET DEFAULT ROLE NAME TO CURRENT_USER" "" "$hidden_role" "$missing"
compare "$nobody" "SET DEFAULT ROLE ALL EXCEPT NAME TO CURRENT_USER" "" "$hidden_role" "$missing"
compare "$nobody" "SET DEFAULT ROLE NONE TO NAME EXCEPT NAME" "" "$hidden_user" "$missing"
compare "$nobody" "SET DEFAULT ROLE NONE TO CURRENT_USER EXCEPT NAME" "" "$hidden_user" "$missing"
compare "$nobody" "GRANT NAME TO $nobody" "" "$hidden_role" "$missing"
compare "$nobody" "REVOKE NAME FROM $nobody" "" "$hidden_role" "$missing"
compare "$nobody" "REVOKE ALL EXCEPT NAME FROM $nobody" "" "$hidden_role" "$missing"
compare "$nobody" "SELECT 1" "&role=NAME" "$hidden_role" "$missing"
compare "$nobody" "SELECT 1" "&role=$granted_role&role=NAME" "$hidden_role" "$missing"

for name in "$hidden_role" "$missing"; do
    $CLICKHOUSE_CURL -sS -o /dev/null -w 'HTTP status %{http_code}\n' "${CLICKHOUSE_URL}&user=${nobody}&role=${name}" --data-binary "SELECT 1"
done

function compare_grantees()
{
    local user=$1
    shift
    compare "$user" "GRANT SELECT ON $t TO NAME" "" "$@"
    compare "$user" "GRANT $granted_role TO NAME" "" "$@"
    compare "$user" "GRANT USAGE ON *.* TO NAME" "" "$@"
    compare "$user" "GRANT CURRENT GRANTS ON *.* TO NAME" "" "$@"
    compare "$user" "GRANT SELECT ON _temporary_and_external_tables.* TO NAME" "" "$@"
    compare "$user" "REVOKE SELECT ON $t FROM NAME" "" "$@"
    compare "$user" "REVOKE $granted_role FROM NAME" "" "$@"
    compare "$user" "REVOKE ALL FROM NAME" "" "$@"
    compare "$user" "REVOKE USAGE ON *.* FROM NAME" "" "$@"
    compare "$user" "REVOKE USAGE ON *.* FROM ALL EXCEPT NAME" "" "$@"
    compare "$user" "SHOW GRANTS FOR NAME" "" "$@"
    compare "$user" "SHOW GRANTS FOR ALL EXCEPT NAME" "" "$@"
}

compare_grantees "$nobody" "$hidden_role" "$hidden_user" "$missing"
compare "$nobody" "GRANT ON CLUSTER test_shard_localhost SELECT ON $t TO NAME" "" "$hidden_role" "$hidden_user" "$missing"

# `ALL` can be any user or role of the server, and the message must not name one of them.
# Each of these statements has to fail: one that is allowed updates every user of the server.
echo "--- FROM ALL"
message "$nobody" "REVOKE ALL FROM ALL"
message "$nobody" "REVOKE ALL EXCEPT $granted_role FROM ALL"
message "$no_grantees" "REVOKE SELECT ON $t FROM ALL"

echo "--- SHOW USERS"
compare_grantees "$show_users" "$hidden_role" "$missing"

echo "--- SHOW ROLES"
compare_grantees "$show_roles" "$hidden_user" "$missing"

# These users have the grant option, but can grant only to the names in their list of `GRANTEES`.
function compare_limited_grantees()
{
    local user=$1
    compare "$user" "GRANT SELECT ON $t TO NAME" "" "$hidden_role" "$hidden_user" "$missing"
    compare "$user" "GRANT USAGE ON *.* TO NAME" "" "$hidden_role" "$hidden_user" "$missing"
    compare "$user" "GRANT CURRENT GRANTS ON *.* TO NAME" "" "$hidden_role" "$hidden_user" "$missing"
    compare "$user" "REVOKE SELECT ON $t FROM NAME" "" "$hidden_role" "$hidden_user" "$missing"
    compare "$user" "REVOKE ALL FROM NAME" "" "$hidden_role" "$hidden_user" "$missing"
    compare "$user" "GRANT ON CLUSTER test_shard_localhost SELECT ON $t TO NAME" "" "$hidden_role" "$hidden_user" "$missing"
}

echo "--- GRANTEES NONE"
compare_limited_grantees "$limited_none"
message "$limited_none" "REVOKE SELECT ON $t FROM ALL"
message "$limited_none" "REVOKE USAGE ON *.* FROM ALL"

echo "--- GRANTEES target_user"
compare_limited_grantees "$limited_list"
compare "$limited_list" "REVOKE NAME FROM $target_user" "" "$hidden_role" "$missing"
compare "$limited_list" "REVOKE ALL EXCEPT NAME FROM $target_user" "" "$hidden_role" "$missing"
compare "$limited_list" "REVOKE SELECT ON $t FROM $target_user EXCEPT NAME" "" "$hidden_role" "$missing"

echo "--- CREATE USER"
compare "$create_user" "CREATE USER $new_user ROLE NAME" "" "$hidden_role" "$missing"
compare "$create_user" "CREATE USER $new_user DEFAULT ROLE NAME" "" "$hidden_role" "$missing"

echo "--- the grant option in a readonly session"
compare "$grantor" "REVOKE SELECT ON $t FROM NAME" "&readonly=1" "$hidden_role" "$hidden_user" "$missing"

echo "--- controls: visible names"
check "$show_roles" "SET ROLE $hidden_role"
check "$show_roles" "SET ROLE $missing"
check "$show_roles" "SELECT 1" "&role=$hidden_role"
check "$show_roles" "SELECT 1" "&role=$missing"
check "$show_both" "SHOW GRANTS FOR $hidden_role"
check "$show_both" "SHOW GRANTS FOR $hidden_user"
check "$show_both" "SHOW GRANTS FOR $missing"
check "$show_both" "GRANT SELECT ON $t TO $hidden_user"
check "$show_both" "GRANT SELECT ON $t TO $missing"
check "$show_both" "GRANT $missing TO $show_both"
echo "REVOKE ALL FROM ALL: $(run "$show_both" "REVOKE ALL FROM ALL" | grep -o 'granted with ADMIN option')"
check "$create_user_show_roles" "CREATE USER $new_user ROLE $missing"
check "$create_user_show_roles" "CREATE USER $new_user DEFAULT ROLE $missing"

echo "--- controls: own names"
check "$nobody" "SET ROLE $granted_role"
check "$nobody" "SET ROLE ALL EXCEPT $granted_role"
check "$nobody" "SET DEFAULT ROLE $granted_role TO CURRENT_USER"
check "$nobody" "SHOW GRANTS FOR $granted_role"
check "$nobody" "SHOW GRANTS FOR $nobody"
check "$nobody" "REVOKE SELECT ON $t FROM $nobody"

echo "--- controls: the right that the statement needs"
check "$grantor" "GRANT SELECT ON $t TO $hidden_role"
check "$grantor" "GRANT SELECT ON $t TO $missing"
check "$grantor" "REVOKE SELECT ON $t FROM $hidden_role"
check "$grantor" "REVOKE ALL ON *.* FROM $hidden_role"
check "$role_admin" "GRANT $granted_role TO $hidden_user"
check "$role_admin" "GRANT $granted_role TO $missing"
check "$role_admin" "GRANT $granted_role, $hidden_role EXCEPT $hidden_role TO $role_admin"
check "$role_admin" "REVOKE ALL EXCEPT $hidden_role FROM $hidden_user"
check "$role_admin" "REVOKE $granted_role, $hidden_role FROM $hidden_user"
check "$alter_user" "SET DEFAULT ROLE $hidden_role TO $target_user"
check "$alter_user" "SET DEFAULT ROLE ALL EXCEPT $hidden_role TO CURRENT_USER"
check "$alter_user" "SET DEFAULT ROLE ALL EXCEPT $missing TO CURRENT_USER"
check "$create_user" "CREATE USER $new_user DEFAULT ROLE ALL EXCEPT $hidden_role"
check "default" "GRANT $missing TO $hidden_user"
check "default" "REVOKE $missing FROM $hidden_user"

echo "--- controls: GRANTEES target_user"
check "$limited_list" "GRANT SELECT ON $t TO $target_user"
check "$limited_list" "REVOKE SELECT ON $t FROM $target_user"

echo "--- controls: GRANTEES ANY EXCEPT target_user"
check "$limited_except" "GRANT SELECT ON $t TO $missing"
check "$limited_except" "GRANT SELECT ON $t TO $target_user"
check "$limited_except" "GRANT SELECT ON $t TO $hidden_user"

$CLICKHOUSE_CLIENT --query "
DROP USER $all_users, $users_with_grantees, $new_user;
DROP ROLE $hidden_role, $granted_role;
DROP TABLE $t;
"
