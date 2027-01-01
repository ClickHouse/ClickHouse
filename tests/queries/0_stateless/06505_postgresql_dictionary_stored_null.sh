#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs the PostgreSQL dictionary source, which is built only with libpqxx

# A self-connect attempt that times out on a slow build is retried, and the failed attempt is reported at Warning.
# The runner fails a test whose stderr is not empty, so keep only Error and above for all of this test's clients.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A PostgreSQL dictionary pointed at this very server: a stored NULL of a Nullable attribute is NULL, and the default
# of the attribute is only for a missing key. An attribute that is not Nullable gets its default for both.
# https://github.com/ClickHouse/ClickHouse/issues/147436

USER_NAME="pg_dict_null_${CLICKHOUSE_DATABASE}"
PG_SOURCE="host '127.0.0.1' port ${CLICKHOUSE_PORT_POSTGRESQL} user '${USER_NAME}' password 'pgpass' db '${CLICKHOUSE_DATABASE}' table 'src'"
ATTRIBUTES="s_empty Nullable(String) DEFAULT '', s_x Nullable(String) DEFAULT 'x', n Nullable(Int32) DEFAULT 7, not_nullable String DEFAULT 'p'"

echo "
DROP USER IF EXISTS ${USER_NAME};
CREATE USER ${USER_NAME} IDENTIFIED WITH plaintext_password BY 'pgpass';
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.* TO ${USER_NAME};

CREATE TABLE src (id UInt64, s_empty Nullable(String), s_x Nullable(String), n Nullable(Int32), not_nullable Nullable(String))
ENGINE = MergeTree ORDER BY id;
INSERT INTO src VALUES (1, NULL, NULL, NULL, NULL), (2, 'a', 'b', 5, 'c');

CREATE DICTIONARY d_hashed (id UInt64, ${ATTRIBUTES})
PRIMARY KEY id SOURCE(POSTGRESQL(${PG_SOURCE})) LAYOUT(HASHED()) LIFETIME(0);

CREATE DICTIONARY d_direct (id UInt64, ${ATTRIBUTES})
PRIMARY KEY id SOURCE(POSTGRESQL(${PG_SOURCE})) LAYOUT(DIRECT());

SELECT '--- HASHED';
SELECT id, dictGet('d_hashed', ('s_empty', 's_x', 'n', 'not_nullable'), id)
FROM (SELECT arrayJoin([1, 2, 3])::UInt64 AS id) ORDER BY id;

SELECT '--- DIRECT';
SELECT id, dictGet('d_direct', ('s_empty', 's_x', 'n', 'not_nullable'), id)
FROM (SELECT arrayJoin([1, 2, 3])::UInt64 AS id) ORDER BY id;

DROP DICTIONARY d_hashed;
DROP DICTIONARY d_direct;
DROP TABLE src;
DROP USER ${USER_NAME};
" | $CLICKHOUSE_CLIENT
