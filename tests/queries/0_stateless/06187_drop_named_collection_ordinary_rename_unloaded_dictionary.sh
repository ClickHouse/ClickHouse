#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# no-replicated-database: the test creates a database with the `Ordinary` engine.
# no-fasttest: named collections are stored in SQL, which the fast test does not set up.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Renaming a never-loaded dictionary of an `Ordinary` database must move the dependency on the
# collection of its source to the new name: a table that reuses the old name must not keep the
# collection in use after the dictionary is dropped.

NC="nc_${CLICKHOUSE_DATABASE}"
DB="${CLICKHOUSE_DATABASE}_ord"

${CLICKHOUSE_CLIENT} --send_logs_level=error -m -q "
SET allow_deprecated_database_ordinary = 1;
CREATE DATABASE ${DB} ENGINE = Ordinary;
CREATE NAMED COLLECTION ${NC} AS host = '127.0.0.1', port = 1, user = 'default', password = '', db = 'default', table = 'missing';
CREATE DICTIONARY ${DB}.d (id UInt64, value String) PRIMARY KEY id SOURCE(CLICKHOUSE(NAME ${NC})) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 1);
RENAME DICTIONARY ${DB}.d TO ${DB}.d2;
CREATE TABLE ${DB}.d (x UInt8) ENGINE = Memory;
"

# The renamed dictionary still uses the collection.
${CLICKHOUSE_CLIENT} --send_logs_level=error -q "DROP NAMED COLLECTION ${NC}" 2>&1 | grep -o -m1 "NAMED_COLLECTION_IS_USED"

${CLICKHOUSE_CLIENT} --send_logs_level=error -m -q "
DROP DICTIONARY ${DB}.d2;
DROP NAMED COLLECTION ${NC};
SELECT count() FROM system.named_collections WHERE name = '${NC}';
DROP DATABASE ${DB};
"
