#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A Merge table and the merge() table function skip a matched table the user cannot SHOW as if it did not exist.
# The query's `_table` / `_database` condition must not run on the name of such a table either:
# a throwing condition would print the name or tell whether the table exists.

user="user_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --multiline -q "
DROP DATABASE IF EXISTS ${CLICKHOUSE_DATABASE}_hidden;
CREATE DATABASE ${CLICKHOUSE_DATABASE}_hidden;
CREATE TABLE ${CLICKHOUSE_DATABASE}.visible (x UInt8) ENGINE = Memory;
CREATE TABLE ${CLICKHOUSE_DATABASE}.hidden (x UInt8) ENGINE = Memory;
CREATE TABLE ${CLICKHOUSE_DATABASE}_hidden.visible (x UInt8) ENGINE = Memory;
INSERT INTO ${CLICKHOUSE_DATABASE}.visible VALUES (1);
INSERT INTO ${CLICKHOUSE_DATABASE}.hidden VALUES (2);
INSERT INTO ${CLICKHOUSE_DATABASE}_hidden.visible VALUES (3);
CREATE TABLE ${CLICKHOUSE_DATABASE}.m (x UInt8) ENGINE = Merge(${CLICKHOUSE_DATABASE}, '^(visible|hidden)\$');
CREATE TABLE ${CLICKHOUSE_DATABASE}.m_db (x UInt8) ENGINE = Merge(REGEXP('^${CLICKHOUSE_DATABASE}(_hidden)?\$'), '^visible\$');
DROP USER IF EXISTS ${user};
CREATE USER ${user} IDENTIFIED WITH no_password;
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.m TO ${user};
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.m_db TO ${user};
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.visible TO ${user};
"

# The user can see `visible`, but neither `hidden` nor the database ${CLICKHOUSE_DATABASE}_hidden.
# Every query gives what it would give if the hidden table did not exist.
${CLICKHOUSE_CLIENT} --user "${user}" --multiline -q "
SELECT count() FROM ${CLICKHOUSE_DATABASE}.m;
SELECT count() FROM ${CLICKHOUSE_DATABASE}.m WHERE NOT throwIf(_table = 'hidden');
SELECT count() FROM ${CLICKHOUSE_DATABASE}.m WHERE NOT throwIf(_table = 'no_such_table');
SELECT count() FROM ${CLICKHOUSE_DATABASE}.m WHERE if(_table = 'visible', 1, toUInt64(_table));
SELECT count() FROM ${CLICKHOUSE_DATABASE}.m_db WHERE NOT throwIf(_database = '${CLICKHOUSE_DATABASE}_hidden');
SELECT count() FROM merge(${CLICKHOUSE_DATABASE}, '^(visible|hidden)\$') WHERE NOT throwIf(_table = 'hidden');
"

# The condition still runs on the names of the tables the user can see, and still prunes them.
${CLICKHOUSE_CLIENT} --user "${user}" --multiline -q "
SELECT count() FROM ${CLICKHOUSE_DATABASE}.m WHERE NOT throwIf(_table = 'visible'); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT count() FROM ${CLICKHOUSE_DATABASE}.m WHERE _table = 'hidden';
SELECT count() FROM ${CLICKHOUSE_DATABASE}.m WHERE _table = 'visible';
"

# For a user who can see `hidden`, the condition runs on its name.
${CLICKHOUSE_CLIENT} --multiline -q "
SELECT count() FROM ${CLICKHOUSE_DATABASE}.m WHERE NOT throwIf(_table = 'hidden'); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
"

${CLICKHOUSE_CLIENT} --multiline -q "
DROP USER IF EXISTS ${user};
DROP DATABASE IF EXISTS ${CLICKHOUSE_DATABASE}_hidden;
"
