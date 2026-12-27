#!/usr/bin/env bash
# `mergeTreeAnalyzeIndexesUUID` needs both its source and the source's original UUID.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./04836_client_dump_schema.lib
. "$CUR_DIR"/04836_client_dump_schema.lib
exec < /dev/null

cleanup()
{
    drop "${D}_a" "${D}_b" "${D}_r"
    run "DROP NAMED COLLECTION IF EXISTS ${D}_nc"
    rm -rf "$WORK"
}
trap cleanup EXIT

run "
CREATE DATABASE ${D}_a;
CREATE DATABASE ${D}_b;
CREATE TABLE ${D}_a.base (id UInt64) ENGINE = Memory;
CREATE TABLE ${D}_b.zzz_src (id UInt64) ENGINE = MergeTree ORDER BY id;
"
uuid=$(run "SELECT uuid FROM system.tables WHERE database = '${D}_b' AND name = 'zzz_src'")
# The materialized view resolves the UUID at creation. The ordinary view has no other edge to its source.
run "
CREATE MATERIALIZED VIEW ${D}_a.aaa ENGINE = Memory AS
SELECT count() AS n FROM ${D}_a.base AS b CROSS JOIN mergeTreeAnalyzeIndexesUUID('$uuid', id > 0) AS i;
CREATE VIEW ${D}_a.aab AS SELECT count() AS n FROM mergeTreeAnalyzeIndexesUUID('$uuid', id > 0);
"

error $CLICKHOUSE_CLIENT --dump-schema="${D}_a" | sed "s/$uuid/<uuid>/"
round_trip "${D}_a,${D}_b"
heads "$WORK/dump.sql"
run "SELECT uuid = toUUID('$uuid') FROM system.tables WHERE database = '${D}_b' AND name = 'zzz_src'"

# A `Remote` engine can resolve the UUID only at the first read after replay.
run "
CREATE DATABASE ${D}_r;
CREATE NAMED COLLECTION ${D}_nc AS host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP};
CREATE TABLE ${D}_r.zzz_src (id UInt64) ENGINE = MergeTree ORDER BY id"
uuid=$(run "SELECT uuid FROM system.tables WHERE database = '${D}_r' AND name = 'zzz_src'")
run "CREATE TABLE ${D}_r.aaa_proxy ENGINE = Remote(${D}_nc, database = mergeTreeAnalyzeIndexesUUID('$uuid', id > 0))"
round_trip "${D}_r"
run "SELECT count() FROM ${D}_r.aaa_proxy"
