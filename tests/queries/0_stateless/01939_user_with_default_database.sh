#!/usr/bin/env bash
# Tags: no-parallel, no-flaky-check, no-replicated-database
# Tag no-parallel: `SYSTEM RELOAD USERS` re-reads every user from the disk, including the users of the tests
# that run at the same time, and the stored form of a user can differ from the one in memory. For example,
# with `access_control_improvements.enable_read_write_grants` disabled (the default), `WRITE ON MSSQL` is stored
# as the grant of the whole source, so after the reload such a user can read as well.


CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT_BINARY}  --query "create database if not exists db_01939"
${CLICKHOUSE_CLIENT_BINARY}  --query "create database if not exists NONE"

#create user by sql
${CLICKHOUSE_CLIENT_BINARY}  --query "drop user if exists u_01939"
${CLICKHOUSE_CLIENT_BINARY}  --query "create user u_01939 default database db_01939"

${CLICKHOUSE_CLIENT_BINARY}  --query "SELECT currentDatabase();"
${CLICKHOUSE_CLIENT_BINARY}  --user=u_01939 --query "SELECT currentDatabase();"

${CLICKHOUSE_CLIENT_BINARY}  --query "alter user u_01939 default database NONE"
${CLICKHOUSE_CLIENT_BINARY}  --query "show create user u_01939"
${CLICKHOUSE_CLIENT_BINARY}  --query "alter user u_01939 default database \`NONE\`"
${CLICKHOUSE_CLIENT_BINARY}  --query "show create user u_01939"

# Verify the database name survives a DiskAccessStorage serialize/reload round trip.
# Before the fix: serializeAccessEntity wrote DEFAULT DATABASE NONE (unquoted) and
# ParserDatabaseOrNone re-parsed it as the sentinel, silently dropping the default database.
${CLICKHOUSE_CLIENT_BINARY}  --query "SYSTEM RELOAD USERS"
${CLICKHOUSE_CLIENT_BINARY}  --query "show create user u_01939"
${CLICKHOUSE_CLIENT_BINARY}  --user=u_01939 --query "SELECT currentDatabase();"

${CLICKHOUSE_CLIENT_BINARY}  --query "drop user u_01939 "
${CLICKHOUSE_CLIENT_BINARY}  --query "drop database db_01939"
${CLICKHOUSE_CLIENT_BINARY}  --query "drop database NONE"
