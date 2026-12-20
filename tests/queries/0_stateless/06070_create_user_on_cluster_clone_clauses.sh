#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database
# Tag zookeeper: ON CLUSTER ships the statement through the distributed DDL queue in Keeper.
# Tag no-fasttest: the fast test runs without Keeper, so there is no distributed DDL queue.
# Tag no-replicated-database: with replicated access storage the ON CLUSTER clause is removed again.

# `ASTCreateUserQuery::clone()` is reached from SQL only when CREATE/ALTER USER carries an
# ON CLUSTER clause: the initiator clones the statement, canonicalizes the clone and distributes the
# *text of the clone* to every replica, so a clause the clone forgets to carry over is simply absent
# from the user that the replica creates. The statements below combine a query-parameterized user
# name with every optional clause the clone has to copy, and each assertion reads one of those
# clauses back out of the system tables.
#
# ROLE and DEFAULT ROLE are asserted independently of each other: the granted set is
# {extra role, default role} while the default set is only {default role}, so losing the ROLE
# clause removes the extra grant (DEFAULT ROLE alone grants only the roles it names) and losing
# the DEFAULT ROLE clause makes the remaining grant non-default.
#
# Documented syntax and defaults: docs/reference/statements/create/user.mdx
# ("[ROLE role [,...]]", "[DEFAULT ROLE role [,...]]", "[GRANTEES ...]", "[SETTINGS ...]"; for
# GRANTEES, "ANY - This user can grant privileges to anyone. It's the default setting"; example
# "CREATE USER john ROLE role1, role2 DEFAULT ROLE role1") and
# docs/reference/statements/alter/user.mdx ("[RENAME TO new_name ...]", "[ADD|MODIFY SETTINGS ...]").

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Users and roles are server-global, so the names carry the test database.
user_06070="user_06070_${CLICKHOUSE_DATABASE}"
renamed_06070="user_06070_renamed_${CLICKHOUSE_DATABASE}"
extra_06070="role_06070_extra_${CLICKHOUSE_DATABASE}"
default_06070="role_06070_default_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS ${user_06070}, ${renamed_06070};
    DROP ROLE IF EXISTS ${extra_06070}, ${default_06070};
    CREATE ROLE ${extra_06070}, ${default_06070};
"

# CREATE USER ON CLUSTER with a parameterized name, two granted roles of which only one is the
# default role, a grantees list and a settings list.
$CLICKHOUSE_CLIENT --param_u="${user_06070}" -q "
    SET distributed_ddl_output_mode = 'none';
    CREATE USER {u:Identifier} ON CLUSTER test_shard_localhost
        ROLE ${extra_06070}, ${default_06070} DEFAULT ROLE ${default_06070}
        GRANTEES NONE SETTINGS max_threads = 1;

    SELECT 'user exists', count() FROM system.users WHERE name = '${user_06070}';
    -- 1 1 2: the extra role is granted and is not a default role, the default role is granted and
    -- is a default role, and nothing else is granted.
    SELECT 'grants: extra, default, total',
        countIf(granted_role_name = '${extra_06070}' AND NOT granted_role_is_default),
        countIf(granted_role_name = '${default_06070}' AND granted_role_is_default),
        count()
        FROM system.role_grants WHERE user_name = '${user_06070}';
    SELECT 'default_roles_all, default_roles, grantees_any, grantees',
        default_roles_all, length(default_roles_list), grantees_any, length(grantees_list)
        FROM system.users WHERE name = '${user_06070}';
    SELECT 'settings', setting_name, value FROM system.settings_profile_elements
        WHERE user_name = '${user_06070}' ORDER BY setting_name;
"

# ALTER USER ON CLUSTER with a parameterized name, RENAME TO and ADD SETTINGS.
$CLICKHOUSE_CLIENT --param_u="${user_06070}" --param_n="${renamed_06070}" -q "
    SET distributed_ddl_output_mode = 'none';
    ALTER USER {u:Identifier} ON CLUSTER test_shard_localhost
        ADD SETTINGS max_threads = 2 RENAME TO {n:Identifier};

    SELECT 'old name gone', count() FROM system.users WHERE name = '${user_06070}';
    SELECT 'renamed user exists', count() FROM system.users WHERE name = '${renamed_06070}';
    SELECT 'settings', setting_name, value FROM system.settings_profile_elements
        WHERE user_name = '${renamed_06070}' ORDER BY setting_name;
    SELECT 'grants kept: extra, default, total',
        countIf(granted_role_name = '${extra_06070}' AND NOT granted_role_is_default),
        countIf(granted_role_name = '${default_06070}' AND granted_role_is_default),
        count()
        FROM system.role_grants WHERE user_name = '${renamed_06070}';
"

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS ${user_06070}, ${renamed_06070};
    DROP ROLE IF EXISTS ${extra_06070}, ${default_06070};
"
