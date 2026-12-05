#!/usr/bin/env bash
# `clickhouse-client --dump-schema` creates the table of the source database of a `Cluster` database before an object
# reading it through the `Cluster` database, like for a `Remote` database.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./04836_client_dump_schema.lib
. "$CUR_DIR"/04836_client_dump_schema.lib
exec < /dev/null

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
