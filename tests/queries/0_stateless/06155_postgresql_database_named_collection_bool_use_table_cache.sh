#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the PostgreSQL integration is not available in the fast test build.

# A boolean `use_table_cache` in a named collection is accepted by the `PostgreSQL` database engine,
# as it is as a positional argument. Nothing connects to the unreachable host.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_LOCAL} --query "
CREATE NAMED COLLECTION pg_true AS host = '127.0.0.1', port = 1, database = 'db', user = 'u', password = 'p', use_table_cache = true;
CREATE NAMED COLLECTION pg_false AS host = '127.0.0.1', port = 1, database = 'db', user = 'u', password = 'p', use_table_cache = false;
CREATE NAMED COLLECTION pg_one AS host = '127.0.0.1', port = 1, database = 'db', user = 'u', password = 'p', use_table_cache = 1;
CREATE NAMED COLLECTION pg_plain AS host = '127.0.0.1', port = 1, database = 'db', user = 'u', password = 'p';
CREATE DATABASE d_true ENGINE = PostgreSQL(pg_true);
CREATE DATABASE d_false ENGINE = PostgreSQL(pg_false);
CREATE DATABASE d_one ENGINE = PostgreSQL(pg_one);
CREATE DATABASE d_override ENGINE = PostgreSQL(pg_plain, use_table_cache = 'true');
CREATE DATABASE d_positional ENGINE = PostgreSQL('127.0.0.1:1', 'db', 'u', 'p', 'public', true);
SELECT name, engine FROM system.databases WHERE name LIKE 'd\\_%' ORDER BY name;
" 2>&1 | grep --text -F -v "ASan doesn't fully support makecontext/swapcontext functions"

# An invalid value is still rejected. The message says `UInt64` for every boolean named-collection key.
${CLICKHOUSE_LOCAL} --query "
CREATE NAMED COLLECTION pg_bad AS host = '127.0.0.1', port = 1, database = 'db', user = 'u', password = 'p', use_table_cache = 'maybe';
CREATE DATABASE d_bad ENGINE = PostgreSQL(pg_bad);
" 2>&1 | grep --text -o -m1 "Cannot extract UInt64 from use_table_cache"
