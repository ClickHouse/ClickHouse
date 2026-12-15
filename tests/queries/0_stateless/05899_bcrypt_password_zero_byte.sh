#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the fast test build has no bcrypt.

# The parser of this branch does not accept query parameters as user names in `DROP USER`, so the queries are run with the user name substituted.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

sed "s/{CLICKHOUSE_DATABASE:Identifier}/${CLICKHOUSE_DATABASE}/g" <<'SQL' | $CLICKHOUSE_CLIENT
CREATE USER {CLICKHOUSE_DATABASE:Identifier} IDENTIFIED WITH bcrypt_password BY 'known-prefix\0suffix'; -- { serverError BAD_ARGUMENTS }
CREATE USER {CLICKHOUSE_DATABASE:Identifier} IDENTIFIED WITH bcrypt_password BY '\0suffix'; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM system.users WHERE name = currentDatabase();

-- sha256_password hashes every byte, so it still accepts a zero byte.
CREATE USER {CLICKHOUSE_DATABASE:Identifier} IDENTIFIED WITH sha256_password BY 'known-prefix\0suffix';
ALTER USER {CLICKHOUSE_DATABASE:Identifier} IDENTIFIED WITH bcrypt_password BY 'known-prefix\0suffix'; -- { serverError BAD_ARGUMENTS }
ALTER USER {CLICKHOUSE_DATABASE:Identifier} ADD IDENTIFIED WITH bcrypt_password BY 'known-prefix\0suffix'; -- { serverError BAD_ARGUMENTS }
SELECT auth_type FROM system.users WHERE name = currentDatabase();

DROP USER {CLICKHOUSE_DATABASE:Identifier};
SQL
