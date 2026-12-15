#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A role, quota, or settings profile with a dot in its name from the users configuration used to be stored
# under the escaped name (`collision\.role`), so it did not collide with an entity named `collision.role`
# created by a query. Now it is stored under the name itself, and the name would resolve to the entity
# from the users configuration. `clickhouse-local` with a durable directory refuses to start in this case,
# the same way as the server does, instead of silently changing what the name refers to.

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_collision"
rm -rf "${DIR}"
mkdir -p "${DIR}"

cat > "${DIR}/config.xml" <<'EOF'
<clickhouse>
    <users_config>users.xml</users_config>
</clickhouse>
EOF

cat > "${DIR}/users.xml" <<'EOF'
<clickhouse>
    <profiles>
        <default/>
    </profiles>
    <users>
        <default>
            <password/>
            <profile>default</profile>
            <quota>default</quota>
            <access_management>1</access_management>
        </default>
    </users>
    <quotas>
        <default/>
    </quotas>
    <roles>
        <collision.role>
            <grants>
                <query>GRANT SELECT ON system.one</query>
            </grants>
        </collision.role>
    </roles>
</clickhouse>
EOF

# No role is created by a query yet: the role from the users configuration is found by its name.
${CLICKHOUSE_LOCAL} --path "${DIR}/data" --config-file "${DIR}/config.xml" -q "SHOW GRANTS FOR \`collision.role\`"

# The role with the same name is created by a query in the same directory (without the users configuration).
${CLICKHOUSE_LOCAL} --path "${DIR}/data" -q "
    CREATE ROLE \`collision.role\`;
    GRANT SELECT ON system.numbers TO \`collision.role\`;
    SHOW GRANTS FOR \`collision.role\`"

${CLICKHOUSE_LOCAL} --path "${DIR}/data" --config-file "${DIR}/config.xml" -q "SHOW GRANTS FOR \`collision.role\`" 2>&1 \
    | grep -oE "ACCESS_ENTITY_ALREADY_EXISTS|role \`collision\.role\` from [a-z_ ]+ has the same name as role \`collision\.role\` in [a-z_ ]+" | sort -u

# Without the role created by a query it starts again.
${CLICKHOUSE_LOCAL} --path "${DIR}/data" -q "DROP ROLE \`collision.role\`"
${CLICKHOUSE_LOCAL} --path "${DIR}/data" --config-file "${DIR}/config.xml" -q "SHOW GRANTS FOR \`collision.role\`"

rm -rf "${DIR}"
