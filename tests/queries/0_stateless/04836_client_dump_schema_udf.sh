#!/usr/bin/env bash
# Tags: no-parallel
# Tag no-parallel: creates SQL user-defined functions named like an engine, a codec, an index type, a table function and
# the `REGEXP` marker of `merge`, which the server would also apply to those names in concurrent queries.
# `clickhouse-client --dump-schema` names a SQL user-defined function only where a stored CREATE calls it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./04836_client_dump_schema.lib
. "$CUR_DIR"/04836_client_dump_schema.lib
exec < /dev/null

# Rarely used names, and an index type arity that no test uses, limit what the functions break in concurrent tests.
functions="GenerateRandom GCD minmax zeros REGEXP"
drop_functions() { local q=""; for f in $functions; do q+="DROP FUNCTION IF EXISTS $f; "; done; run "$q"; }
trap drop_functions EXIT

drop_functions
run "
CREATE DATABASE ${D}_a;
CREATE TABLE ${D}_a.m (x UInt64) ENGINE = GenerateRandom;
CREATE TABLE ${D}_a.t (x UInt64 CODEC(GCD, LZ4), INDEX i x TYPE minmax) ENGINE = MergeTree ORDER BY x;
CREATE VIEW ${D}_a.v AS SELECT zero FROM zeros(3);
CREATE TABLE ${D}_a.mr (x UInt64) ENGINE = Merge(REGEXP('^${D}_a\$'), '^t\$');
CREATE VIEW ${D}_a.vr AS SELECT x FROM merge(REGEXP('^${D}_a\$'), '^t\$');
CREATE VIEW ${D}_a.vrr (x UInt64) AS SELECT x FROM remote('127.0.0.2', merge(REGEXP('^${D}_a\$'), '^t\$'));
CREATE FUNCTION GenerateRandom AS () -> 1;
CREATE FUNCTION GCD AS (x) -> x;
CREATE FUNCTION minmax AS (a, b, c, d, e, f, g) -> 1;
CREATE FUNCTION zeros AS (x) -> x;
CREATE FUNCTION REGEXP AS (x) -> x;
"
$CLICKHOUSE_CLIENT --dump-schema="${D}_a" > /dev/null 2> "$WORK/dump.err"
echo "dump rc=$?"
drop_functions
normalize < "$WORK/dump.err"

drop "${D}_a"
rm -rf "$WORK"
