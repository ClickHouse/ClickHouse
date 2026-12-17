#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

catalog=$(mktemp -d "${CLICKHOUSE_TMP}/udt-filter.XXXXXX")
trap 'rm -rf -- "${catalog:?}"' EXIT

${CLICKHOUSE_LOCAL} --path "${catalog}" --multiquery <<'SQL'
    CREATE TYPE Sample AS UInt64 CHECK VALUE > 0;
    CREATE TYPE sample AS String;
    SELECT name FROM system.user_defined_types WHERE name LIKE '%ample' ORDER BY name;
    SELECT count() FROM system.user_defined_types WHERE lower(name) = 'sample';
    SELECT name FROM system.user_defined_types WHERE name IN (SELECT arrayJoin(['Sample', 'absent']));
SQL

# An exact lookup must not open other entries. Make an unrelated file fail if parsed.
printf '%s\n' 'CREATE TYPE Other AS Int64' > "${catalog}/user_defined_types/Unrelated.sql"
${CLICKHOUSE_LOCAL} --path "${catalog}" --multiquery <<'SQL'
    SELECT create_query FROM system.user_defined_types WHERE name = 'Sample';
    SELECT count() FROM system.user_defined_types WHERE name = 'missing';
    SELECT base_type, name FROM system.user_defined_types
        WHERE name IN ('Sample', 'sample', 'Sample', 'missing') ORDER BY name;
    SELECT name FROM system.user_defined_types WHERE name = 'Sample' AND base_type = 'String';
    SELECT name FROM system.user_defined_types WHERE name = 'Unrelated'; -- { serverError CORRUPTED_DATA }
SQL
