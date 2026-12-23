#!/usr/bin/env bash
# `clickhouse-client --dump-schema` creates the table of the source database of a `Cluster` database before an object
# reading it through the `Cluster` database, like for a `Remote` database, also one given a named collection.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./04836_client_dump_schema.lib
. "$CUR_DIR"/04836_client_dump_schema.lib
exec < /dev/null

# A fuzzed copy of the `Remote` database would still require the collection after cleanup.
CLICKHOUSE_CLIENT+=" --ast_fuzzer_any_query=0"

# The materialized view `a.mv` reads `c.t` when it is created, which is `z.t` through the `Cluster` database `c`,
# so the dump must create `z.t` before it although `a` is before `z` by name.
run "
CREATE DATABASE ${D}_z;
CREATE TABLE ${D}_z.t (x UInt8) ENGINE = Memory;
CREATE DATABASE ${D}_c ENGINE = Cluster('test_shard_localhost', '${D}_z');
CREATE DATABASE ${D}_a;
CREATE MATERIALIZED VIEW ${D}_a.mv ENGINE = Memory AS SELECT x FROM ${D}_c.t;
"
dbs="${D}_a,${D}_c,${D}_z"
$CLICKHOUSE_CLIENT --dump-schema="$dbs" > "$WORK/cluster.sql"
heads "$WORK/cluster.sql"
round_trip "$dbs"
drop "${D}_a" "${D}_c" "${D}_z"

# A `Remote` database given only a named collection reads the database that the collection names.
run "
CREATE NAMED COLLECTION ${D}_nc AS host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}, database = '${D}_z';
CREATE DATABASE ${D}_z;
CREATE TABLE ${D}_z.t (x UInt8) ENGINE = Memory;
CREATE DATABASE ${D}_p ENGINE = Remote(${D}_nc);
CREATE DATABASE ${D}_a;
CREATE MATERIALIZED VIEW ${D}_a.mv ENGINE = Memory AS SELECT x FROM ${D}_p.t;
"
dbs="${D}_a,${D}_p,${D}_z"
$CLICKHOUSE_CLIENT --dump-schema="$dbs" > "$WORK/remote.sql" 2>/dev/null
heads "$WORK/remote.sql"
round_trip "$dbs"
drop "${D}_a" "${D}_p" "${D}_z"
run "DROP NAMED COLLECTION ${D}_nc"

# `merge` over a `Remote` database reads the tables of its source database.
run "
CREATE DATABASE ${D}_z;
CREATE TABLE ${D}_z.base (id UInt64) ENGINE = Memory;
CREATE VIEW ${D}_z.zzz_src AS SELECT id FROM ${D}_z.base;
CREATE DATABASE ${D}_m ENGINE = Remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', '${D}_z');
CREATE DATABASE ${D}_a;
CREATE TABLE ${D}_a.base (id UInt64) ENGINE = Memory;
CREATE MATERIALIZED VIEW ${D}_a.aaa ENGINE = Memory AS
SELECT b.id AS id FROM ${D}_a.base AS b INNER JOIN merge('${D}_m', '^zzz_src\$') AS m ON b.id = m.id;
"
dbs="${D}_a,${D}_m,${D}_z"
$CLICKHOUSE_CLIENT --dump-schema="$dbs" > "$WORK/merge.sql" 2>/dev/null
heads "$WORK/merge.sql"
round_trip "$dbs"
drop "${D}_a" "${D}_m" "${D}_z"

# `merge` over a `Remote` database of a `Remote` database reads the tables at the end of the chain.
run "
CREATE DATABASE ${D}_d;
CREATE TABLE ${D}_d.base (id UInt64) ENGINE = Memory;
CREATE VIEW ${D}_d.zzz_src AS SELECT id FROM ${D}_d.base;
CREATE DATABASE ${D}_p1 ENGINE = Remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', '${D}_d');
CREATE DATABASE ${D}_p2 ENGINE = Remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', '${D}_p1');
CREATE MATERIALIZED VIEW ${D}_d.aaa ENGINE = Memory AS
SELECT b.id AS id FROM ${D}_d.base AS b INNER JOIN merge('${D}_p2', '^zzz_src\$') AS m ON b.id = m.id;
"
dbs="${D}_d,${D}_p1,${D}_p2"
$CLICKHOUSE_CLIENT --dump-schema="$dbs" > "$WORK/chain.sql" 2>/dev/null
heads "$WORK/chain.sql"
round_trip "$dbs"
drop "${D}_d" "${D}_p1" "${D}_p2"
