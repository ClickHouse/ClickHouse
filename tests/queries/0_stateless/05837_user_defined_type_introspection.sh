#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

run_id=$(${CLICKHOUSE_CLIENT} --query 'SELECT hex(generateUUIDv4()) FORMAT TabSeparated')
type_name="udt_inspect_${CLICKHOUSE_DATABASE}_${run_id}"
type_user="${type_name}_user"
test_db="${type_name}_db"
local_dir=$(mktemp -d "${CLICKHOUSE_TMP}/udt-introspection.XXXXXX")

function cleanup()
{
    rm -rf -- "${local_dir:?}"
    ${CLICKHOUSE_CLIENT} --multiquery --query "
        SET ast_fuzzer_any_query = 0, ignore_drop_queries_probability = 0;
        DROP TYPE IF EXISTS ${type_name};
        DROP TYPE IF EXISTS ${type_name}_denied;
        DROP USER IF EXISTS ${type_user};
        DROP DATABASE IF EXISTS ${test_db} SYNC;
    "
}
trap cleanup EXIT

${CLICKHOUSE_LOCAL} --path "${local_dir}" --multiquery <<'SQL'
    CREATE DATABASE inspect_catalog ENGINE = Atomic;
    USE inspect_catalog;
    CREATE TYPE InspectCase AS Int64 CHECK VALUE > 0 CHECK VALUE < 100;
    CREATE TYPE inspectcase AS String CHECK notEmpty(VALUE);
    CREATE TABLE before_replace (x InspectCase) ENGINE = Memory;
SQL

# Old catalogs stored an escaped identifier as the filename. On a case-sensitive
# filesystem, a hard link also exercises enumeration of a legacy case alias.
metadata_dir="${local_dir}/user_defined_types"
printf '%s\n' 'CREATE TYPE `Legacy$Inspect` AS UInt64' > "${metadata_dir}/Legacy%24Inspect.sql"
if [[ ! -e "${metadata_dir}/legacy%24inspect.sql" ]]; then
    ln "${metadata_dir}/Legacy%24Inspect.sql" "${metadata_dir}/legacy%24inspect.sql"
fi
printf '%s\n' 'CREATE TYPE Unpublished AS UInt64' > "${metadata_dir}/Unpublished.sql.tmp"

${CLICKHOUSE_LOCAL} --path "${local_dir}" --multiquery <<'SQL'
    SELECT name, base_type, create_query FROM system.user_defined_types ORDER BY name;
    USE inspect_catalog;
    CREATE OR REPLACE TYPE InspectCase AS UInt64 CHECK VALUE > 10;
    CREATE TABLE after_replace (x InspectCase) ENGINE = Memory;
    SELECT name, base_type, create_query FROM system.user_defined_types WHERE name = 'InspectCase';
    SELECT table, type FROM system.columns
        WHERE database = currentDatabase() AND table IN ('before_replace', 'after_replace') ORDER BY table;
    SELECT table, name, type, expression FROM system.constraints
        WHERE database = currentDatabase() AND table IN ('before_replace', 'after_replace') ORDER BY table, name;
SQL

table_ddl=$(${CLICKHOUSE_LOCAL} --path "${local_dir}" --database inspect_catalog --query 'SHOW CREATE TABLE before_replace FORMAT TSVRaw')
[[ "$table_ddl" == *'CHECK x > 0'* && "$table_ddl" == *'CHECK x < 100'* && "$table_ddl" != *'InspectCase'* ]]
type_ddl=$(${CLICKHOUSE_LOCAL} --path "${local_dir}" --query "
    SELECT create_query FROM system.user_defined_types WHERE name = 'InspectCase' FORMAT TSVRaw")

${CLICKHOUSE_LOCAL} --path "${local_dir}" --multiquery <<SQL
    SET async_insert = 0, ignore_drop_queries_probability = 0;
    USE inspect_catalog;
    DROP TYPE InspectCase;
    SELECT name FROM system.user_defined_types WHERE lower(name) = 'inspectcase' ORDER BY name;
    ${type_ddl};
    CREATE TABLE replayed (x InspectCase) ENGINE = Memory;
    INSERT INTO replayed VALUES (10); -- { serverError VIOLATED_CONSTRAINT }
    INSERT INTO replayed VALUES (11);
    SELECT x FROM replayed;
SQL

${CLICKHOUSE_CLIENT} --multiquery --query "
    CREATE DATABASE ${test_db} ENGINE = Atomic;
    CREATE TYPE ${type_name} AS Int64 CHECK VALUE > 0;
    CREATE USER ${type_user};
    GRANT SELECT ON system.user_defined_types TO ${type_user};
    GRANT CREATE TABLE ON ${test_db}.* TO ${type_user};
    GRANT TABLE ENGINE ON Memory TO ${type_user};
"

${CLICKHOUSE_CLIENT} --user "${type_user}" --multiquery --query "
    SELECT create_query FROM system.user_defined_types WHERE name = '${type_name}'; -- { serverError ACCESS_DENIED }
    SELECT count() FROM system.user_defined_types; -- { serverError ACCESS_DENIED }
    CREATE TABLE ${test_db}.restricted_use (x ${type_name}) ENGINE = Memory;
"

${CLICKHOUSE_CLIENT} --multiquery --query "
    SELECT type FROM system.columns WHERE database = '${test_db}' AND table = 'restricted_use' AND name = 'x';
    REVOKE SELECT ON system.user_defined_types FROM ${type_user};
    GRANT SHOW TYPES ON *.* TO ${type_user};
"
${CLICKHOUSE_CLIENT} --user "${type_user}" --multiquery --query "
    SELECT base_type, position(create_query, 'CHECK VALUE > 0') > 0
    FROM system.user_defined_types WHERE name = '${type_name}';
    CREATE TYPE ${type_name}_denied AS String; -- { serverError ACCESS_DENIED }
    DROP TYPE ${type_name}; -- { serverError ACCESS_DENIED }
"
