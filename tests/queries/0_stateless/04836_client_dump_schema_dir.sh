#!/usr/bin/env bash
# `clickhouse-client --dump-schema-dir`: one file per database, written and printed in replay order.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./04836_client_dump_schema.lib
. "$CUR_DIR"/04836_client_dump_schema.lib
exec < /dev/null

# `a` reads `z`, the Overlay `o` needs `z`, and `b` reads through `o`, so the order is not the name order.
# The materialized views `b.mv` and `a.mv_merge` read `o.t` when they are created, so stdout must write them after `z.t`.
run "
CREATE DATABASE ${D}_z;
CREATE TABLE ${D}_z.u (x UInt8) ENGINE = Memory;
CREATE TABLE ${D}_z.t (x UInt8, c UInt8 MATERIALIZED x IN ${D}_z.u) ENGINE = MergeTree ORDER BY x;
CREATE DATABASE ${D}_a;
CREATE TABLE ${D}_a.tgt (x UInt8) ENGINE = MergeTree ORDER BY x;
CREATE MATERIALIZED VIEW ${D}_a.mv TO ${D}_a.tgt AS SELECT x FROM ${D}_z.t;
CREATE DATABASE ${D}_o ENGINE = Overlay('${D}_z');
CREATE DATABASE ${D}_b;
CREATE VIEW ${D}_b.v AS SELECT x FROM ${D}_o.t;
CREATE MATERIALIZED VIEW ${D}_b.mv ENGINE = Memory AS SELECT x FROM ${D}_o.t;
CREATE TABLE ${D}_a.base (x UInt8) ENGINE = Memory;
CREATE MATERIALIZED VIEW ${D}_a.mv_merge TO ${D}_a.tgt AS SELECT b.x AS x FROM ${D}_a.base AS b JOIN merge('${D}_o', '^t\$') AS m ON b.x = m.x;
"
dbs="${D}_a,${D}_b,${D}_o,${D}_z"

echo '--- files, in the printed order'
$CLICKHOUSE_CLIENT --dump-schema="$dbs" --dump-schema-dir="$WORK/dir" > "$WORK/order.txt"
normalize < "$WORK/order.txt"
files=$(grep -oE '[^ ]+\.sql$' "$WORK/order.txt")
for file in $files; do
    echo "$(basename "$file" | normalize):"
    heads "$file"
done

echo '--- stdout writes an Overlay after its source, and a reader of the Overlay after the source table'
$CLICKHOUSE_CLIENT --dump-schema="$dbs" > "$WORK/stdout.sql"
heads "$WORK/stdout.sql"
drop "${D}_a" "${D}_b" "${D}_o" "${D}_z"
$CLICKHOUSE_CLIENT --multiquery --queries-file "$WORK/stdout.sql"
echo "replay rc=$?"

echo '--- replaying the files in that order gives the same dump'
drop "${D}_a" "${D}_b" "${D}_o" "${D}_z"
for file in $files; do
    $CLICKHOUSE_CLIENT --multiquery --queries-file "$file" || echo "replay of $(basename "$file" | normalize) failed"
done
$CLICKHOUSE_CLIENT --dump-schema="$dbs" --dump-schema-dir="$WORK/dir2" > /dev/null
diff -r "$WORK/dir" "$WORK/dir2" && echo 'equal'

echo '--- a reader through Remote databases follows the source table'
# `rc.mv` reads `rz.t` through the chain `rb` -> `rm` -> `rz`, and `ry.mv` reads its own `ry.t` through `rh`.
run "
CREATE DATABASE ${D}_rz;
CREATE TABLE ${D}_rz.t (x UInt8) ENGINE = Memory;
CREATE DATABASE ${D}_rm ENGINE = Remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', '${D}_rz');
CREATE DATABASE ${D}_rb ENGINE = Remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', '${D}_rm');
CREATE DATABASE ${D}_rc;
CREATE MATERIALIZED VIEW ${D}_rc.mv ENGINE = Memory AS SELECT x FROM ${D}_rb.t;
CREATE DATABASE ${D}_ry;
CREATE TABLE ${D}_ry.t (x UInt8) ENGINE = Memory;
CREATE DATABASE ${D}_rh ENGINE = Remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', ${D}_ry);
CREATE MATERIALIZED VIEW ${D}_ry.mv ENGINE = Memory AS SELECT x FROM ${D}_rh.t;
"
rdbs="${D}_rb,${D}_rc,${D}_rh,${D}_rm,${D}_ry,${D}_rz"
$CLICKHOUSE_CLIENT --dump-schema="$rdbs" > "$WORK/remote.sql"
heads "$WORK/remote.sql"
$CLICKHOUSE_CLIENT --dump-schema="$rdbs" --dump-schema-dir="$WORK/remote" > "$WORK/remote_order.txt"
normalize < "$WORK/remote_order.txt"
drop "${D}_rb" "${D}_rc" "${D}_rh" "${D}_rm" "${D}_ry" "${D}_rz"
$CLICKHOUSE_CLIENT --multiquery --queries-file "$WORK/remote.sql"
echo "replay rc=$?"
drop "${D}_rb" "${D}_rc" "${D}_rh" "${D}_rm" "${D}_ry" "${D}_rz"
for file in $(grep -oE '[^ ]+\.sql$' "$WORK/remote_order.txt"); do
    $CLICKHOUSE_CLIENT --multiquery --queries-file "$file" || echo "replay of $(basename "$file" | normalize) failed"
done
$CLICKHOUSE_CLIENT --dump-schema="$rdbs" --dump-schema-dir="$WORK/remote2" > /dev/null
diff -r "$WORK/remote" "$WORK/remote2" && echo 'equal'

echo '--- a cycle between databases is refused in dir mode only'
run "
CREATE DATABASE ${D}_c1;
CREATE DATABASE ${D}_c2;
CREATE VIEW ${D}_c1.v (x UInt8) AS SELECT x FROM remote('127.0.0.2', ${D}_c2.v);
CREATE VIEW ${D}_c2.v AS SELECT x FROM ${D}_c1.v;
"
error $CLICKHOUSE_CLIENT --dump-schema="${D}_c1,${D}_c2" --dump-schema-dir="$WORK/cycle"
$CLICKHOUSE_CLIENT --dump-schema="${D}_c1,${D}_c2" 2>&1 > /dev/null | normalize

echo '--- a file that cannot be opened'
mkdir -p "$WORK/bad/${D}_z.sql"
error $CLICKHOUSE_CLIENT --dump-schema="${D}_z" --dump-schema-dir="$WORK/bad"

drop "${D}_a" "${D}_b" "${D}_o" "${D}_z" "${D}_c1" "${D}_c2" "${D}_rb" "${D}_rc" "${D}_rh" "${D}_rm" "${D}_ry" "${D}_rz"
rm -rf "$WORK"
