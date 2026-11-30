#!/usr/bin/env bash
# Tags: no-parallel
# Tag no-parallel: one case dumps every database of the server.
# `clickhouse-client --dump-schema-dir`: one file per database, written and printed in replay order.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./04836_client_dump_schema.lib
. "$CUR_DIR"/04836_client_dump_schema.lib
exec < /dev/null

# `a` reads `z`, the Overlay `o` needs `z`, and `b` reads through `o`, so the order is not the name order.
run "
CREATE DATABASE ${D}_z;
CREATE TABLE ${D}_z.t (x UInt8) ENGINE = MergeTree ORDER BY x;
CREATE DATABASE ${D}_a;
CREATE TABLE ${D}_a.tgt (x UInt8) ENGINE = MergeTree ORDER BY x;
CREATE MATERIALIZED VIEW ${D}_a.mv TO ${D}_a.tgt AS SELECT x FROM ${D}_z.t;
CREATE DATABASE ${D}_o ENGINE = Overlay('${D}_z');
CREATE DATABASE ${D}_b;
CREATE VIEW ${D}_b.v AS SELECT x FROM ${D}_o.t;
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

echo '--- stdout writes an Overlay after its source'
$CLICKHOUSE_CLIENT --dump-schema="$dbs" > "$WORK/stdout.sql"
heads "$WORK/stdout.sql" | grep DATABASE

echo '--- replaying the files in that order gives the same dump'
drop "${D}_a" "${D}_b" "${D}_o" "${D}_z"
for file in $files; do
    $CLICKHOUSE_CLIENT --multiquery --queries-file "$file" || echo "replay of $(basename "$file" | normalize) failed"
done
$CLICKHOUSE_CLIENT --dump-schema="$dbs" --dump-schema-dir="$WORK/dir2" > /dev/null
diff -r "$WORK/dir" "$WORK/dir2" && echo 'equal'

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

echo '--- every database except the excluded ones'
$CLICKHOUSE_CLIENT --dump-schema --dump-schema-exclude=default > "$WORK/all.sql" 2>/dev/null
echo "rc=$?"
echo "test databases: $(grep -cE "^CREATE DATABASE ${D}_(a|b|o|z|c1|c2)\$" "$WORK/all.sql")"
echo "default: $(grep -cE '^CREATE DATABASE (IF NOT EXISTS )?default$' "$WORK/all.sql")"

drop "${D}_a" "${D}_b" "${D}_o" "${D}_z" "${D}_c1" "${D}_c2"
rm -rf "$WORK"
