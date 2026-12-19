#!/usr/bin/env bash
# Tags: no-ordinary-database, no-replicated-database
# Tag no-ordinary-database: the test needs the UUID of the current database, which only Atomic and Replicated databases have.
# Tag no-replicated-database: a Replicated database executes CREATE through the DDL worker, which reports these errors differently.

# Table lookups that take the error paths of DatabaseCatalog::getTableImpl
# (src/Interpreters/DatabaseCatalog.cpp): a table UUID that belongs to a database, a table
# UUID that belongs to nothing, a lookup in the temporary database that must not report why
# it failed, and a lookup in a database that does not exist but whose name is one edit away
# from a registered one. Expected behaviour: docs/reference/statements/exists.mdx ("Returns a
# single UInt8-type column, which contains the single value 0 if the table or database does
# not exist"); the error code of a table UUID that a database already uses is the one of the
# regression test 03837_db_table_uuid_collision.sh for
# https://github.com/ClickHouse/ClickHouse/issues/98615.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} --query "CREATE TABLE src (a UInt8) ENGINE = Memory"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE dst (a UInt8) ENGINE = Memory"

# A view target identifier accepts a UUID but no query parameter
# (ParserViewTargets.cpp, allow_query_parameter = false), so the UUID is substituted here.
db_uuid=$(${CLICKHOUSE_CLIENT} --query "SELECT uuid FROM system.databases WHERE name = currentDatabase()")
new_uuid=$(${CLICKHOUSE_CLIENT} --query "SELECT generateUUIDv4()")

# 1. The UUID of the TO target is the UUID of a database, not of a table.
${CLICKHOUSE_CLIENT} --query \
    "CREATE MATERIALIZED VIEW mv_db_uuid TO dst UUID '${db_uuid}' AS SELECT a FROM src" 2>&1 \
    | grep -oF 'TABLE_ALREADY_EXISTS' | head -n 1

# 2. The UUID of the TO target belongs to no database and to no table.
${CLICKHOUSE_CLIENT} --query \
    "CREATE MATERIALIZED VIEW mv_new_uuid TO dst UUID '${new_uuid}' AS SELECT a FROM src" 2>&1 \
    | grep -oF 'UNKNOWN_TABLE' | head -n 1

# 3. EXISTS VIEW looks the table up without asking for an exception, so the database that
# holds the temporary tables of every user answers the documented "does not exist" instead of
# reporting that direct access to it is refused.
${CLICKHOUSE_CLIENT} --query "EXISTS VIEW _temporary_and_external_tables.no_such_table"

# 4. The database of the TO target does not exist, but a registered database name is one edit away.
${CLICKHOUSE_CLIENT} --query \
    "CREATE MATERIALIZED VIEW mv_no_db TO syste.one AS SELECT a FROM src" 2>&1 \
    | grep -oF 'UNKNOWN_DATABASE' | head -n 1
