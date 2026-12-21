#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Requires postgresql-client

set -eu
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PG_USER="postgresql_user_06323_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${PG_USER} HOST IP '127.0.0.1' IDENTIFIED WITH no_password"
trap '${CLICKHOUSE_CLIENT} -q "DROP USER ${PG_USER}"' EXIT

function run_psql()
{
    psql --host 127.0.0.1 --port "${CLICKHOUSE_PORT_POSTGRESQL}" "${CLICKHOUSE_DATABASE}" --user "${PG_USER}" \
        --no-psqlrc --tuples-only --no-align 2>&1
}

run_psql <<'SQL'
DEALLOCATE ALL;
PREPARE keep_me AS SELECT 42;
PREPARE "ALL" AS SELECT 1;
DEALLOCATE "ALL";
PREPARE other AS SELECT 2;
DEALLOCATE PREPARE other;
EXECUTE keep_me;
DEALLOCATE PREPARE ALL;
PREPARE keep_me AS SELECT 7;
EXECUTE keep_me;
DEALLOCATE keep_me;
SQL

# An error can close the connection, so check each removed name in a fresh session.
for command in 'DEALLOCATE ALL' 'DEALLOCATE PREPARE aLl'; do
    for name in s1 s2; do
        run_psql <<SQL | grep -o 'Unknown statement'
PREPARE s1 AS SELECT 1;
PREPARE s2 AS SELECT 2;
${command};
EXECUTE ${name};
SQL
    done
done
