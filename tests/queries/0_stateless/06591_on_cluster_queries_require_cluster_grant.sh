#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An `ON CLUSTER` query requires the `CLUSTER` grant, and the server setting
# `access_control_improvements.on_cluster_queries_require_cluster_grant` (`true` by default)
# turns that requirement off again for backward compatibility. Documented in
# docs/reference/statements/grant.mdx (section CLUSTER) and in
# docs/reference/settings/server-settings/settings/access-control.mdx.
#
# Both levers are server-config keys, so `clickhouse-local --config-file` is the interface:
# it authenticates the session as a user of `users_config`, so grants apply to it.
# Every case below prints the error code name of its statement, or NO_ERROR when it succeeded.

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "${DIR}"

# A `default` user that holds every `SYSTEM` privilege but no `CLUSTER` grant, so a denial
# below can only come from the missing `CLUSTER` grant.
cat > "${DIR}/user_without_cluster.xml" <<'INNER_EOF'
<clickhouse>
    <profiles><default/></profiles>
    <users><default>
        <password/>
        <grants><query>GRANT SYSTEM ON *.*</query></grants>
    </default></users>
</clickhouse>
INNER_EOF

# The same user, with the `CLUSTER` grant added.
cat > "${DIR}/user_with_cluster.xml" <<'INNER_EOF'
<clickhouse>
    <profiles><default/></profiles>
    <users><default>
        <password/>
        <grants>
            <query>GRANT SYSTEM ON *.*</query>
            <query>GRANT CLUSTER ON *.*</query>
        </grants>
    </default></users>
</clickhouse>
INNER_EOF

# The requirement at its default value, for the user without the grant ...
cat > "${DIR}/required.xml" <<'INNER_EOF'
<clickhouse>
    <users_config>user_without_cluster.xml</users_config>
    <remote_servers><one_replica><shard><replica>
        <host>localhost</host><port>9000</port>
    </replica></shard></one_replica></remote_servers>
</clickhouse>
INNER_EOF

# ... the same, but for the user that holds the grant ...
cat > "${DIR}/required_granted.xml" <<'INNER_EOF'
<clickhouse>
    <users_config>user_with_cluster.xml</users_config>
    <remote_servers><one_replica><shard><replica>
        <host>localhost</host><port>9000</port>
    </replica></shard></one_replica></remote_servers>
</clickhouse>
INNER_EOF

# ... and the requirement turned off, again for the user without the grant.
cat > "${DIR}/not_required.xml" <<'INNER_EOF'
<clickhouse>
    <users_config>user_without_cluster.xml</users_config>
    <remote_servers><one_replica><shard><replica>
        <host>localhost</host><port>9000</port>
    </replica></shard></one_replica></remote_servers>
    <access_control_improvements>
        <on_cluster_queries_require_cluster_grant>false</on_cluster_queries_require_cluster_grant>
    </access_control_improvements>
</clickhouse>
INNER_EOF

# Print the error code name of a statement, or NO_ERROR when it did not fail. A statement that
# gets past the `CLUSTER` check reaches the distributed DDL queue, which this local server has
# no ZooKeeper for: NO_ELEMENTS_IN_CONFIG therefore means "the access check let the query pass".
error_code() {
    local output
    output=$(${CLICKHOUSE_LOCAL} --config-file "${DIR}/$1" --query "$2" 2>&1)
    if [ -z "${output}" ]; then
        echo "NO_ERROR"
    else
        echo "${output}" | sed -n 's/^Code: [0-9]*\..*(\([A-Z_]*\))$/\1/p'
    fi
}

echo "-- without ON CLUSTER the user may run the statement"
error_code required.xml "SYSTEM RELOAD USERS"

echo "-- ON CLUSTER without the CLUSTER grant is denied"
error_code required.xml "SYSTEM RELOAD USERS ON CLUSTER one_replica"

echo "-- ON CLUSTER with the CLUSTER grant passes the check"
error_code required_granted.xml "SYSTEM RELOAD USERS ON CLUSTER one_replica"

echo "-- with the requirement turned off the CLUSTER grant is not needed"
error_code not_required.xml "SYSTEM RELOAD USERS ON CLUSTER one_replica"

rm -r "${DIR}"
