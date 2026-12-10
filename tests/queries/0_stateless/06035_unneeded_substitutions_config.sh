#!/usr/bin/env bash
# A value of a configuration is plain text: `${...}` inside it is not a reference to an environment variable
# or to another key, whether the configuration is a file, a named collection or the definition of a dictionary.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

nc="nc_substitutions_${CLICKHOUSE_DATABASE}"
nc_secret="nc_substitutions_secret_${CLICKHOUSE_DATABASE}"
user="user_substitutions_${CLICKHOUSE_DATABASE}"
source_user="user_substitutions_source_${CLICKHOUSE_DATABASE}"
db_atomic="${CLICKHOUSE_DATABASE}_atomic"

function cleanup()
{
    $CLICKHOUSE_CLIENT --multiquery --query "
        SET check_named_collection_dependencies = false;
        DROP DICTIONARY IF EXISTS dict_definition;
        DROP DICTIONARY IF EXISTS dict_collection;
        DROP DICTIONARY IF EXISTS dict_collection_name;
        DROP DATABASE IF EXISTS ${db_atomic};
        DROP NAMED COLLECTION IF EXISTS ${nc};
        DROP NAMED COLLECTION IF EXISTS ${nc_secret};
        DROP USER IF EXISTS ${user};
        DROP USER IF EXISTS ${source_user};"
}
trap cleanup EXIT
cleanup

echo '--- A configuration file'
config="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.xml"
cat > "$config" <<'XML'
<clickhouse>
    <macros>
        <environment>${system.env.PATH}</environment>
        <another_key>${macros.environment}</another_key>
    </macros>
</clickhouse>
XML
$CLICKHOUSE_LOCAL --config-file "$config" --query "SELECT getMacro('environment'), getMacro('another_key')"
rm "$config"

echo '--- The definition of a dictionary'
$CLICKHOUSE_CLIENT --multiquery --query "
    CREATE DICTIONARY dict_definition (k UInt64, v String) PRIMARY KEY k
        SOURCE(CLICKHOUSE(QUERY 'SELECT 1 AS k, ''\${dictionary.comment}'' AS v'))
        LAYOUT(FLAT()) LIFETIME(0) COMMENT 'The text of the comment';
    SELECT dictGet(dict_definition, 'v', 1);"

echo '--- A named collection'
$CLICKHOUSE_CLIENT --multiquery --query "
    CREATE NAMED COLLECTION ${nc} AS
        host = 'localhost', port = ${CLICKHOUSE_PORT_TCP}, user = 'default', password = '', db = 'system',
        query = 'SELECT 1 AS k, ''\${db}'' AS v';
    CREATE DICTIONARY dict_collection (k UInt64, v String) PRIMARY KEY k
        SOURCE(CLICKHOUSE(NAME ${nc})) LAYOUT(FLAT()) LIFETIME(0);
    SELECT dictGet(dict_collection, 'v', 1);"

echo '--- The name of a named collection in the definition of a dictionary'
# A grant on the collection named `${dictionary.comment}` is not a grant on the collection named by the comment.
$CLICKHOUSE_CLIENT --multiquery --query "
    CREATE USER ${user};
    GRANT SOURCES ON *.* TO ${user};
    GRANT CREATE DICTIONARY, DROP DICTIONARY, dictGet ON ${CLICKHOUSE_DATABASE}.* TO ${user};
    GRANT NAMED COLLECTION ON \`\${dictionary.comment}\` TO ${user};"
# shellcheck disable=SC2016  # The pattern is the literal `${dictionary.comment}`.
$CLICKHOUSE_CLIENT --user "${user}" --multiquery --query "
    CREATE DICTIONARY dict_collection_name (k UInt64, v String) PRIMARY KEY k
        SOURCE(CLICKHOUSE(NAME '\${dictionary.comment}')) LAYOUT(FLAT()) LIFETIME(0) COMMENT '${nc}';
    SELECT dictGet(dict_collection_name, 'v', 1);" 2>&1 | grep -o -F 'There is no named collection `${dictionary.comment}`' | head -1

echo '--- An argument that overrides a key of a named collection'
# The user may use the collection but may not see its secrets, and a reference to them is not a way to read them.
# The dictionary is in an `Atomic` database, because in a `Replicated` one any key besides `NAME` requires
# `SHOW NAMED COLLECTIONS SECRETS` (`dictionaries_named_collection_overrides_on_other_hosts_require_secrets`).
$CLICKHOUSE_CLIENT --multiquery --query "
    CREATE USER ${source_user} IDENTIFIED WITH plaintext_password BY 'The text of the password';
    CREATE NAMED COLLECTION ${nc_secret} AS
        host = 'localhost', port = ${CLICKHOUSE_PORT_TCP}, user = '${source_user}',
        password = 'The text of the password', db = 'system';
    CREATE DATABASE ${db_atomic} ENGINE = Atomic;
    GRANT NAMED COLLECTION ON ${nc_secret} TO ${user};
    GRANT CREATE DICTIONARY, DROP DICTIONARY, dictGet ON ${db_atomic}.* TO ${user};"
$CLICKHOUSE_CLIENT --user "${user}" --multiquery --query "
    CREATE DICTIONARY ${db_atomic}.dict_override (k UInt64, v String) PRIMARY KEY k
        SOURCE(CLICKHOUSE(NAME ${nc_secret} QUERY 'SELECT 1 AS k, ''\${password}'' AS v'))
        LAYOUT(FLAT()) LIFETIME(0);
    SELECT dictGet('${db_atomic}.dict_override', 'v', 1);"
