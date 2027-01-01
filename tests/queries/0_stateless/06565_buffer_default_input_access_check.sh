#!/usr/bin/env bash

# The read warns about the missing column.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A default of a `Buffer` column that the destination lacks reads other columns of the destination: they need the grant too.
# `other` is never granted: no query here reads it.

user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
db=${CLICKHOUSE_DATABASE}

${CLICKHOUSE_CLIENT} <<SQL
CREATE TABLE $db.dst (s String, secret String, other String) ENGINE = MergeTree ORDER BY s;
INSERT INTO $db.dst VALUES ('public', 'hidden', '');
CREATE TABLE $db.buf (s String, secret String, other String, x String DEFAULT secret)
ENGINE = Buffer($db, dst, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);

DROP USER IF EXISTS $user;
CREATE USER $user;
GRANT SELECT ON $db.buf TO $user;
GRANT SELECT(s, x) ON $db.dst TO $user;
SQL

${CLICKHOUSE_CLIENT} --user "$user" --query "SELECT x FROM $db.buf" 2>&1 | grep -o -m1 "Not enough privileges"
${CLICKHOUSE_CLIENT} --user "$user" --query "SELECT s FROM $db.buf"

${CLICKHOUSE_CLIENT} --query "GRANT SELECT(secret) ON $db.dst TO $user"
${CLICKHOUSE_CLIENT} --user "$user" --query "SELECT x FROM $db.buf"

${CLICKHOUSE_CLIENT} <<SQL
DROP USER $user;
DROP TABLE $db.buf;
DROP TABLE $db.dst;
SQL
