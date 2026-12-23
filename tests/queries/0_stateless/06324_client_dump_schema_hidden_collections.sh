#!/usr/bin/env bash
# A user can see the stored `CREATE` statements without seeing the named collections that they use.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./04836_client_dump_schema.lib
. "$CUR_DIR"/04836_client_dump_schema.lib
exec < /dev/null

# A fuzzed copy of the `Remote` database would still require the collection after cleanup.
CLICKHOUSE_CLIENT+=" --ast_fuzzer_any_query=0"

cleanup()
{
    drop "${D}_a" "${D}_p" "${D}_z"
    run "DROP NAMED COLLECTION IF EXISTS ${D}_nc; DROP NAMED COLLECTION IF EXISTS ${D}_table_nc;
         DROP NAMED COLLECTION IF EXISTS ${D}_url_nc; DROP USER IF EXISTS ${D}_reader"
    rm -rf "$WORK"
}
trap cleanup EXIT

run "
CREATE DATABASE ${D}_z;
CREATE TABLE ${D}_z.t (id UInt64) ENGINE = Memory;
CREATE NAMED COLLECTION ${D}_nc AS host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}, database = '${D}_z';
CREATE DATABASE ${D}_p ENGINE = Remote(${D}_nc);
CREATE DATABASE ${D}_a;
CREATE MATERIALIZED VIEW ${D}_a.mv ENGINE = Memory AS SELECT id FROM ${D}_p.t;
CREATE USER ${D}_reader IDENTIFIED WITH no_password HOST LOCAL;
GRANT SHOW ON ${D}_a.* TO ${D}_reader;
GRANT SHOW ON ${D}_p.* TO ${D}_reader;
GRANT SHOW ON ${D}_z.* TO ${D}_reader;
GRANT SELECT ON system.named_collections TO ${D}_reader;
GRANT SELECT ON system.databases TO ${D}_reader;
GRANT SELECT ON system.tables TO ${D}_reader;
GRANT SELECT ON system.functions TO ${D}_reader"

# The catalog query succeeds with no rows. The dump must still put the source before the materialized view.
$CLICKHOUSE_CLIENT --user "${D}_reader" -q "SELECT count() FROM system.named_collections WHERE name = '${D}_nc'"
dbs="${D}_a,${D}_p,${D}_z"
$CLICKHOUSE_CLIENT --user "${D}_reader" --dump-schema="$dbs" > "$WORK/dump.sql" 2> "$WORK/dump.err"
normalize < "$WORK/dump.err"
heads "$WORK/dump.sql"
drop "${D}_a" "${D}_p" "${D}_z"
$CLICKHOUSE_CLIENT --multiquery --queries-file "$WORK/dump.sql"
echo "replay rc=$?"

# A table function, a table engine and a dictionary source can also reference a hidden collection.
# The cluster identifier in a positional `remote` call must not produce a collection warning.
run "
CREATE NAMED COLLECTION ${D}_table_nc AS host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}, database = '${D}_z', table = 't';
CREATE NAMED COLLECTION ${D}_url_nc AS url = 'http://127.0.0.1:1/data.csv', format = 'CSV';
CREATE TABLE ${D}_a.u (id UInt64) ENGINE = URL(${D}_url_nc);
CREATE VIEW ${D}_a.v AS SELECT id FROM remote(${D}_table_nc);
CREATE TABLE ${D}_a.t (id UInt64) ENGINE = Remote(${D}_table_nc);
CREATE DICTIONARY ${D}_a.d (id UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(NAME ${D}_table_nc)) LAYOUT(FLAT()) LIFETIME(0);
CREATE VIEW ${D}_a.c (id UInt64) AS SELECT id FROM remote(test_shard_localhost, ${D}_z.t)"
$CLICKHOUSE_CLIENT --user "${D}_reader" --dump-schema="$dbs" 2>&1 > /dev/null | grep 'may use named collection' | normalize
