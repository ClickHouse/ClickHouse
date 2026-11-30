#!/usr/bin/env bash
# `clickhouse-client --dump-schema`: dependency order, round trip, selectors and errors.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./04836_client_dump_schema.lib
. "$CUR_DIR"/04836_client_dump_schema.lib
exec < /dev/null

# `zzz_src` sorts after its readers, so the order must come from dependencies.
run "
CREATE DATABASE ${D}_a;
CREATE DATABASE ${D}_b;
USE ${D}_a;
CREATE TABLE zzz_src (id UInt64, v String) ENGINE = MergeTree ORDER BY id;
CREATE VIEW v1 AS SELECT * FROM zzz_src;
CREATE VIEW v0 AS SELECT * FROM v1;
CREATE TABLE zzy_join (id UInt64, w String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE tgt (id UInt64, v String, w String) ENGINE = MergeTree ORDER BY id;
CREATE MATERIALIZED VIEW mv_join TO tgt AS SELECT s.id AS id, s.v AS v, j.w AS w FROM zzz_src AS s INNER JOIN zzy_join AS j ON s.id = j.id;
CREATE MATERIALIZED VIEW mv_inner ENGINE = MergeTree ORDER BY id AS SELECT id FROM zzz_src;
CREATE TABLE rtgt (c UInt64) ENGINE = MergeTree ORDER BY c;
CREATE MATERIALIZED VIEW rmv REFRESH AFTER 1 HOUR TO rtgt AS SELECT count() AS c FROM zzz_src;
CREATE DICTIONARY dict (id UInt64, v String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'zzz_src')) LAYOUT(FLAT()) LIFETIME(0);
CREATE TABLE uses_dict (id UInt64, v String DEFAULT dictGet('${D}_a.dict', 'v', id)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE kv (k UInt64, w String) ENGINE = Join(ANY, LEFT, k);
CREATE TABLE uses_kv (k UInt64, w String DEFAULT joinGet('kv', 'w', k)) ENGINE = MergeTree ORDER BY k;
CREATE MATERIALIZED VIEW mv_merge ENGINE = MergeTree ORDER BY id AS SELECT m.id AS id FROM tgt AS t LEFT JOIN merge('${D}_a', '^zzz_src\$') AS m ON t.id = m.id;
CREATE VIEW pv AS SELECT * FROM zzz_src WHERE id = {p:UInt64};
CREATE VIEW over_pv AS SELECT * FROM ${D}_a.pv(p = 1);
CREATE TABLE \`.inner.fake\` (x UInt8) ENGINE = Memory;
CREATE TABLE checked (id UInt64, CONSTRAINT c CHECK (SELECT count() FROM ${D}_a.zzz_src) >= 0) ENGINE = MergeTree ORDER BY id;
CREATE VIEW ${D}_b.v AS SELECT * FROM ${D}_a.zzz_src;
"

echo '--- order'
round_trip "${D}_a,${D}_b"
heads "$WORK/dump.sql"
normalize < "$WORK/dump.err"
echo "refreshable view dumped with EMPTY: $(grep -c 'REFRESH AFTER 1 HOUR .* EMPTY ' "$WORK/dump.sql")"
echo "rows in its target after replay: $($CLICKHOUSE_CLIENT -q "SELECT count() FROM ${D}_a.rtgt")"

echo '--- settings that reshape results leave the dump unchanged'
for option in --limit=1 --format=Null --additional_result_filter=0; do
    $CLICKHOUSE_CLIENT "$option" --dump-schema="${D}_a,${D}_b" 2>/dev/null | cmp -s - "$WORK/dump.sql" && echo "$option: same"
done

echo '--- selectors'
run "CREATE DATABASE \`${D}_x,y\`"
$CLICKHOUSE_CLIENT --dump-schema="\`${D}_x,y\`" > "$WORK/comma.sql"
heads "$WORK/comma.sql"
$CLICKHOUSE_CLIENT --dump-schema=" ${D}_b , ${D}_b" 2>&1 > "$WORK/b.sql" | normalize
heads "$WORK/b.sql"
error $CLICKHOUSE_CLIENT --dump-schema="${D}_nope"
error $CLICKHOUSE_CLIENT --dump-schema=system
error $CLICKHOUSE_CLIENT --dump-schema="${D}_a" --dump-schema-exclude="${D}_b"
error $CLICKHOUSE_CLIENT --dump-schema=' , '
error $CLICKHOUSE_CLIENT --dump-schema-exclude="${D}_b"
error $CLICKHOUSE_CLIENT --dump-schema-dir="$WORK/dir"
error $CLICKHOUSE_CLIENT --dump-schema="${D}_a" --query 'SELECT 1'

echo '--- a cycle through remote() is written last, with a warning'
# `a3` sorts first but reads `v1`, so it follows the cycle.
run "
CREATE DATABASE ${D}_c;
CREATE VIEW ${D}_c.v1 (x UInt8) AS SELECT x FROM remote('127.0.0.2', ${D}_c.v2);
CREATE VIEW ${D}_c.v2 AS SELECT x FROM ${D}_c.v1;
CREATE VIEW ${D}_c.a3 AS SELECT x FROM ${D}_c.v1;
CREATE TABLE ${D}_c.t (x UInt8) ENGINE = Memory;
"
round_trip "${D}_c"
heads "$WORK/dump.sql"
normalize < "$WORK/dump.err"

echo '--- an object naming the UUID-named inner table of a materialized view is refused'
uuid=$(run "
CREATE DATABASE ${D}_u;
CREATE TABLE ${D}_u.src (x UInt8) ENGINE = Memory;
CREATE MATERIALIZED VIEW ${D}_u.mv ENGINE = Memory AS SELECT x FROM ${D}_u.src;
SELECT uuid FROM system.tables WHERE database = '${D}_u' AND name = 'mv';
")
run "CREATE VIEW ${D}_u.reads_inner AS SELECT * FROM ${D}_u.\`.inner_id.${uuid}\`"
error $CLICKHOUSE_CLIENT --dump-schema="${D}_u" | sed "s/${uuid}/UUID/"

drop "${D}_a" "${D}_b" "${D}_c" "${D}_u" "${D}_x,y"
rm -rf "$WORK"
