#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_cached_obsolete_${CLICKHOUSE_DATABASE}"
profile="p_cached_obsolete_${CLICKHOUSE_DATABASE}"
setting="function_implementation"
value="cached_profile_probe"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${user}; DROP SETTINGS PROFILE IF EXISTS ${profile}" >/dev/null
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -q "
    CREATE SETTINGS PROFILE ${profile} SETTINGS ${setting} = '${value}';
    CREATE USER ${user} IDENTIFIED WITH no_password SETTINGS PROFILE '${profile}';"

echo "-- First login resolves and publishes the cached profile snapshot"
${CLICKHOUSE_CLIENT} --user "${user}" -q "SELECT getSetting('${setting}')"
${CLICKHOUSE_CLIENT} -q "
    SELECT count() = 1
    FROM system.warnings
    WHERE message LIKE 'Queries or settings profiles changed obsolete settings since the server start: %'
      AND message LIKE '%''${setting}''%'"

echo "-- A new connection reuses the same immutable profile generation"
${CLICKHOUSE_CLIENT} --user "${user}" -q "SELECT getSetting('${setting}')"
${CLICKHOUSE_CLIENT} -q "
    SELECT count() = 1
    FROM system.warnings
    WHERE message LIKE 'Queries or settings profiles changed obsolete settings since the server start: %'
      AND message LIKE '%''${setting}''%'"
