#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The name of a user, role, quota, or settings profile in the users configuration is the name of an element.
# A dot, an opening square bracket, and a backslash have a special meaning in a config key, so the keys of such
# elements are escaped with a backslash, and the backslash itself is escaped as well. Otherwise the definition of
# an entity with such a name is not found, or is looked for under another name.
# A name with a backslash or a square bracket cannot be written in XML, but it can in YAML.

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_users_config"
rm -rf "${DIR}"
mkdir -p "${DIR}"

cat > "${DIR}/config.xml" <<'EOF'
<clickhouse>
    <users_config>users.yaml</users_config>
</clickhouse>
EOF

cat > "${DIR}/users.yaml" <<'EOF'
profiles:
  default: {}
  'pro\file.with[brackets]':
    max_threads: 3
users:
  default:
    password: ''
    profile: default
    quota: default
    access_management: 1
  'us\er.with[brackets]':
    password: ''
    profile: 'pro\file.with[brackets]'
    quota: 'quo\ta.with[brackets]'
    grants:
      query: 'GRANT `ro\\le.with[brackets]`'
    databases:
      'data\base.with[brackets]':
        'ta\ble.with[brackets]':
          filter: 'x = 1'
roles:
  'back\slash':
    grants:
      query: 'GRANT SELECT ON system.one'
  # If the backslash was not escaped, the key of this name would read as the element `dot` inside the element `backslash\`.
  'backslash\.dot':
    grants:
      query: 'GRANT SELECT ON system.two'
  # Not the second element named `index`.
  'index[1]':
    grants:
      query: 'GRANT SELECT ON system.three'
  'ro\le.with[brackets]':
    grants:
      query: 'GRANT SELECT ON system.four'
  'two.dots.role':
    grants:
      query: 'GRANT SELECT ON system.five'
quotas:
  default: {}
  'quo\ta.with[brackets]':
    interval:
      duration: 3600
      queries: 100
EOF

cat > "${DIR}/queries.sql" <<'EOF'
SELECT 'users';
SELECT name FROM system.users WHERE name != 'default' ORDER BY name;
SELECT 'roles';
SELECT name FROM system.roles ORDER BY name;
SELECT 'profiles';
SELECT name FROM system.settings_profiles WHERE name != 'default' ORDER BY name;
SELECT 'quotas';
SELECT name FROM system.quotas WHERE name != 'default' ORDER BY name;

SELECT 'definitions';
SHOW GRANTS FOR `back\\slash`;
SHOW GRANTS FOR `backslash\\.dot`;
SHOW GRANTS FOR `index[1]`;
SHOW GRANTS FOR `ro\\le.with[brackets]`;
SHOW GRANTS FOR `us\\er.with[brackets]`;
SHOW CREATE SETTINGS PROFILE `pro\\file.with[brackets]`;
SHOW CREATE QUOTA `quo\\ta.with[brackets]`;
SHOW CREATE USER `us\\er.with[brackets]`;
SELECT name, short_name, database, table, select_filter, apply_to_list FROM system.row_policies;

-- A role, quota, or settings profile from the users configuration used to be stored under the name
-- with a backslash before every dot, and this old name still refers to it. Only exactly the old name does.
SELECT 'old names';
SHOW GRANTS FOR `two\\.dots\\.role`;
SHOW GRANTS FOR `ro\\le\\.with[brackets]`;
SHOW GRANTS FOR `two\\.dots.role`; -- { serverError UNKNOWN_ROLE }
SHOW GRANTS FOR `two.dots\\.role`; -- { serverError UNKNOWN_ROLE }
SHOW GRANTS FOR `back\\\\slash`; -- { serverError UNKNOWN_ROLE }
EOF

${CLICKHOUSE_LOCAL} --config-file "${DIR}/config.xml" --format TSVRaw --queries-file "${DIR}/queries.sql" 2>&1

rm -rf "${DIR}"
