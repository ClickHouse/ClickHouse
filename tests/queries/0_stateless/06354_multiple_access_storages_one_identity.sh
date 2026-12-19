#!/usr/bin/env bash
# A user name that exists in two user directories is refused at login: "A user is not allowed to log
# in if a user with the same name exists in another user directory (for example, an LDAP user and a
# local user with the same name)" (docs/changelogs/v26.11.6.4-stable.md, pull request 131728). The
# same name with the same id in several directories is one identity instead, and any of them may
# authenticate it - the contract written at src/Access/MultipleAccessStorage.cpp:535-542 for
# directories that derive both the name and the id of a user from a verified identity.
#
# clickhouse-local is where both cases fit in one test: it authenticates `default`
# (src/Client/LocalConnection.cpp), and with an explicit --path it holds two user directories, the
# users config and <path>/access. The id of a users.xml user is derived from its name
# (UsersConfigParser::generateID) while DiskAccessStorage takes the id of an entity from the name of
# its <uuid>.sql file, so writing that file under the id read from system.users is what gives the
# two directories one identity; `CREATE USER default` would be refused as a duplicate name.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

D="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME}.access"
rm -rf "${D}"
mkdir -p "${D}/one_identity/access" "${D}/two_users/access"

cat <<EOF >"${D}/config.xml"
<clickhouse>
    <user_directories>
        <users_xml>
            <path>users.xml</path>
        </users_xml>
    </user_directories>
</clickhouse>
EOF

# The profile name is the witness of which directory authenticated: the copy in the access
# directory below carries no profile and no grant at all.
cat <<EOF >"${D}/users.xml"
<clickhouse>
    <profiles>
        <default></default>
        <users_xml_profile></users_xml_profile>
    </profiles>
    <users>
        <default>
            <password></password>
            <networks>
                <ip>::/0</ip>
            </networks>
            <profile>users_xml_profile</profile>
            <quota>default</quota>
            <access_management>1</access_management>
        </default>
    </users>
    <quotas>
        <default></default>
    </quotas>
</clickhouse>
EOF

# The server settings after -- keep this second server process out of the container's cgroup limit,
# as 04902_access_entity_map_setting_round_trip.sh does.
local_query()
{
    ${CLICKHOUSE_LOCAL} --config-file "${D}/config.xml" "$@" -- --max_server_memory_usage=8G --memory_worker_use_cgroup=0
}

# Without --path the access directory is replaced by an empty in-memory storage, so this reads the
# id that the users config itself gives to `default`.
ID=$(local_query -q "SELECT id FROM system.users WHERE name = 'default'")

# One identity: the same name under the same id in both directories. Login succeeds, and the query
# below needs the access management of the users.xml copy to read system.users at all.
printf 'ATTACH USER default IDENTIFIED WITH no_password;\n' >"${D}/one_identity/access/${ID:?}.sql"
local_query --path "${D}/one_identity" -q "
    SELECT count(), uniqExact(id) FROM system.users WHERE name = 'default';
    SELECT arrayStringConcat(currentProfiles(), ',');"

# Two users: the same name under a different id in each directory. Login is refused.
printf 'ATTACH USER default IDENTIFIED WITH no_password;\n' >"${D}/two_users/access/4e0f2ec5-4c4f-4b4e-9c1c-7b6d1a0d6a2f.sql"
local_query --path "${D}/two_users" -q "SELECT 1" 2>&1 >/dev/null | grep -o -m1 'AUTHENTICATION_FAILED'

rm -rf "${D}"
