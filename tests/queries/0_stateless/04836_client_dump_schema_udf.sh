#!/usr/bin/env bash
# Tags: no-parallel
# Tag no-parallel: creates SQL user-defined functions named like an engine, a codec, an index type and a table function,
# which the server would also apply to those names in concurrent queries.
# `clickhouse-client --dump-schema` names a SQL user-defined function only where a stored CREATE calls it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./04836_client_dump_schema.lib
. "$CUR_DIR"/04836_client_dump_schema.lib
exec < /dev/null

functions="Memory ZSTD minmax zeros"
drop_functions() { local q=""; for f in $functions; do q+="DROP FUNCTION IF EXISTS $f; "; done; run "$q"; }

drop_functions
run "
CREATE DATABASE ${D}_a;
CREATE TABLE ${D}_a.m (x UInt64) ENGINE = Memory;
CREATE TABLE ${D}_a.t (x UInt64 CODEC(ZSTD(3)), INDEX i x TYPE minmax) ENGINE = MergeTree ORDER BY x;
CREATE VIEW ${D}_a.v AS SELECT zero FROM zeros(3);
CREATE FUNCTION Memory AS () -> 1;
CREATE FUNCTION ZSTD AS (x) -> x;
CREATE FUNCTION minmax AS () -> 1;
CREATE FUNCTION zeros AS (x) -> x;
"
$CLICKHOUSE_CLIENT --dump-schema="${D}_a" > /dev/null 2> "$WORK/dump.err"
echo "dump rc=$?"
drop_functions
normalize < "$WORK/dump.err"

drop "${D}_a"
rm -rf "$WORK"
