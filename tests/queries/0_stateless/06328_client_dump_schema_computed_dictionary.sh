#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# shellcheck source=./04836_client_dump_schema.lib
. "$CUR_DIR"/04836_client_dump_schema.lib
exec < /dev/null

# The AST fuzzer can switch a database to an engine without a UUID, leaving its copy behind after cleanup.
CLICKHOUSE_CLIENT+=" --ast_fuzzer_any_query=0"

db="${D}_expr"
trap 'drop "$db"; rm -rf "$WORK"' EXIT

# Replaying the table function validates its structure before the first read. The server does not
# list the dependencies of the `DEFAULT` expressions embedded in that string.
run "
CREATE DATABASE $db;
CREATE DICTIONARY $db.zzz_rules (id UInt64, v UInt64) PRIMARY KEY id
    SOURCE(CLICKHOUSE(QUERY 'SELECT toUInt64(1) AS id, toUInt64(42) AS v'))
    LAYOUT(FLAT()) LIFETIME(0);
CREATE TABLE $db.zzz_lookup (id UInt64, v UInt64) ENGINE = Join(ANY, LEFT, id);
CREATE TABLE $db.aaa_proxy (x UInt64) AS url('http://127.0.0.1:1/unused', 'TSV',
    'x UInt64 DEFAULT dictGetUInt64(concat(''$db.'', ''zzz_rules''), ''v'', toUInt64(1))');
CREATE TABLE $db.aab_join (x UInt64) AS url('http://127.0.0.1:1/unused', 'TSV',
    concat('x UInt64 DEFAULT join', 'Get(concat(''$db.'', ''zzz_lookup''), ''v'', toUInt64(1))'));
CREATE TABLE $db.aac_unknown (x UInt64) AS url('http://127.0.0.1:1/unused', 'TSV',
    'x UInt64 DEFAULT dictGetUInt64(reverse(reverse(''$db.zzz_rules'')), ''v'', toUInt64(1))');
CREATE VIEW $db.after_unknown AS SELECT x FROM $db.aac_unknown;
"

round_trip "$db"
heads "$WORK/dump.sql"
normalize < "$WORK/dump.err"
