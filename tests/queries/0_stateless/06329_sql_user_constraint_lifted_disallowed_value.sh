#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# "Multiple constraint profiles" of docs/concepts/features/configuration/settings/constraints-on-settings.mdx:
# with `settings_constraints_replace_previous` the last constraint for a setting replaces the previous ones
# as a whole, "including fields that are not set in the new constraint"; with the setting off every unset
# constraint type is taken from the previous profile instead. So a SQL-defined user may not keep a constraint
# that leaves out the `disallowed` value of the system profile, which is not in its own chain: that would lift
# it. A `const` replacement is allowed, because `const` forbids every change of the setting (same document:
# "the user cannot change the corresponding setting at all"), so the bounds it leaves out cannot be used.
# The views run as their definer, which logs in as that user.

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "${DIR}"
trap 'rm -r "${DIR}"' EXIT

write_config()
{
    cat > "${DIR}/users_$1.xml" <<INNER_EOF
<clickhouse>
    <profiles>
        <default></default>
        <system>
            <constraints>
                <max_result_rows>
                    <min>1000</min>
                    <max>100000</max>
                    <disallowed>5000</disallowed>
                </max_result_rows>
            </constraints>
        </system>
    </profiles>
    <users>
        <default>
            <password></password>
            <networks><ip>::/0</ip></networks>
            <profile>default</profile>
            <quota>default</quota>
            <access_management>1</access_management>
        </default>
    </users>
    <quotas>
        <default></default>
    </quotas>
</clickhouse>
INNER_EOF

    cat > "${DIR}/config_$1.xml" <<INNER_EOF
<clickhouse>
    <users_config>users_$1.xml</users_config>
    <system_profile>system</system_profile>
    <access_control_improvements>
        <settings_constraints_replace_previous>$2</settings_constraints_replace_previous>
    </access_control_improvements>
</clickhouse>
INNER_EOF
}

write_config replace true
write_config merge false

QUERY="
    CREATE ROLE r_min SETTINGS max_result_rows MIN 1000;
    CREATE USER u_const IDENTIFIED WITH no_password SETTINGS max_result_rows CONST;
    CREATE USER u_bounds IDENTIFIED WITH no_password SETTINGS max_result_rows MIN 1000 MAX 100000;
    GRANT r_min TO u_const;
    GRANT SELECT ON system.settings TO u_const, u_bounds;
    CREATE VIEW v_const DEFINER = u_const SQL SECURITY DEFINER
        AS SELECT min, max, readonly FROM system.settings WHERE name = 'max_result_rows';
    CREATE VIEW v_bounds DEFINER = u_bounds SQL SECURITY DEFINER
        AS SELECT min, max, readonly FROM system.settings WHERE name = 'max_result_rows';
    SELECT 'CONST'; SELECT * FROM v_const;
    SELECT 'BOUNDS'; SELECT * FROM v_bounds;
"

# Print the labels, the bounds that the definer gets and the name of the error code that refuses a login.
run_variant()
{
    mkdir -p "${DIR}/path_$1"
    ${CLICKHOUSE_LOCAL} --path "${DIR}/path_$1" --config-file "${DIR}/config_$1.xml" \
            --ignore-error -n --query "${QUERY}" 2>&1 \
        | sed -n -E -e 's/^.*[(]([A-Z_]{4,})[)]$/\1/p' -e '/^[A-Z]+$/p' -e '/^[0-9]/p'
}

echo "-- the constraint of the user replaces the one of the system profile"
run_variant replace
echo "-- the disallowed value of the system profile is taken over"
run_variant merge
