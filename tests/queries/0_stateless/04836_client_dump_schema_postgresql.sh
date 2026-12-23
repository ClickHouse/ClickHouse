#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel
# Tag no-fasttest: uses the PostgreSQL engine.
# Tag no-parallel: a PostgreSQL database makes unfiltered system.tables scans of other tests log connection warnings.
# `clickhouse-client --dump-schema` warns about a database engine that uses a named collection.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./04836_client_dump_schema.lib
. "$CUR_DIR"/04836_client_dump_schema.lib
exec < /dev/null

# A fuzzed copy of the `PostgreSQL` database would still require the collection after cleanup.
CLICKHOUSE_CLIENT+=" --ast_fuzzer_any_query=0"

collection="CREATE NAMED COLLECTION ${D}_pg AS host = 'localhost', port = 1, user = 'u', password = 'p', database = 'd'"
run "
$collection;
CREATE DATABASE ${D}_pg ENGINE = PostgreSQL(${D}_pg);
"
$CLICKHOUSE_CLIENT --dump-schema="${D}_pg" > "$WORK/dump.sql" 2> "$WORK/dump.err"
echo "dump rc=$?"
normalize < "$WORK/dump.err"

drop "${D}_pg"
$CLICKHOUSE_CLIENT --multiquery --queries-file "$WORK/dump.sql"
echo "replay with the collection rc=$?"

drop "${D}_pg"
run "DROP NAMED COLLECTION ${D}_pg"
rm -rf "$WORK"
