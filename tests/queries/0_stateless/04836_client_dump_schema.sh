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
CREATE TABLE checked (id UInt64, CONSTRAINT c CHECK id IN (SELECT id FROM ${D}_a.zzz_src)) ENGINE = MergeTree ORDER BY id;
CREATE VIEW ${D}_b.v AS SELECT * FROM ${D}_a.zzz_src;
CREATE TABLE loop (x UInt64) ENGINE = Memory;
CREATE MATERIALIZED VIEW a_mv ENGINE = Memory AS SELECT x FROM loop WHERE x IN (SELECT id FROM loop(${D}_a.v0) LIMIT 1);
CREATE VIEW bad_merge (id UInt64) AS SELECT id FROM merge('${D}_a', '(');
CREATE VIEW bad_merge_pv AS SELECT id FROM merge('${D}_a', '(') WHERE id = {p:UInt64};
CREATE MATERIALIZED VIEW mv_merge_db ENGINE = Memory AS SELECT m.id AS id FROM tgt AS t LEFT JOIN merge(concat('${D}', '_a'), '^uses_dict\$') AS m ON t.id = m.id;
CREATE MATERIALIZED VIEW mv_merge_re ENGINE = Memory AS SELECT m.id AS id FROM tgt AS t LEFT JOIN merge('${D}_a', concat('^uses_', 'dict\$')) AS m ON t.id = m.id;
CREATE TABLE from_file (id UInt64) AS file('${D}_b.v', 'CSV');
CREATE TABLE uses_structure (v String) AS null('v String DEFAULT dictGet(''${D}_a.dict'', ''v'', toUInt64(1))');
CREATE DICTIONARY dict_where (id UInt64, v String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'zzz_src' WHERE 'id IN (SELECT id FROM v1)')) LAYOUT(FLAT()) LIFETIME(0);
CREATE DICTIONARY dict_query (id UInt64, v String) PRIMARY KEY id SOURCE(CLICKHOUSE(QUERY 'SELECT id, v FROM v0')) LAYOUT(FLAT()) LIFETIME(0);
CREATE VIEW throwing_structure AS SELECT * FROM values('s String', 'x String DEFAULT (SELECT TOP 1 1 LIMIT 1)');
SET flatten_nested = 0;
CREATE TABLE nested (k UInt64, n Nested(a UInt8)) ENGINE = MergeTree ORDER BY k;
"

echo '--- order'
round_trip "${D}_a,${D}_b"
grep '^SET ' "$WORK/dump.sql"
heads "$WORK/dump.sql"
normalize < "$WORK/dump.err"
echo "refreshable view dumped with EMPTY: $(grep -c 'REFRESH AFTER 1 HOUR .* EMPTY ' "$WORK/dump.sql")"
echo "rows in its target after replay: $($CLICKHOUSE_CLIENT -q "SELECT count() FROM ${D}_a.rtgt")"

echo '--- session settings that shape or limit results leave the dump unchanged'
for option in --limit=1 --format=Null --additional_result_filter=0 --use_query_cache=1 --max_query_size=250; do
    $CLICKHOUSE_CLIENT "$option" --dump-schema="${D}_a,${D}_b" 2>/dev/null | cmp -s - "$WORK/dump.sql" && echo "$option: same"
done
echo '--- a result limit that the catalog exceeds fails the dump'
$CLICKHOUSE_CLIENT --max_result_rows=1 --dump-schema="${D}_a,${D}_b" > "$WORK/limited.sql" 2> "$WORK/limited.err"
echo "rc=$? $(grep -oE '\(TOO_MANY_ROWS_OR_BYTES\)' "$WORK/limited.err" | head -1), bytes written: $(wc -c < "$WORK/limited.sql" | tr -d ' ')"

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
error $CLICKHOUSE_CLIENT --dump-schema="${D}_b" --dump-schema-dir=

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

echo '--- in a cycle, a view stored with its columns is written first'
# The computed regexp gives `zz_v` an edge to every table of the database, `aa_mv` included.
run "
CREATE DATABASE ${D}_m;
CREATE TABLE ${D}_m.zzz_t (id UInt64) ENGINE = MergeTree ORDER BY id;
CREATE VIEW ${D}_m.zz_v (id UInt64) AS SELECT id FROM merge('${D}_m', concat('^zzz', '_t\$'));
CREATE TABLE ${D}_m.aaa_tgt (id UInt64) ENGINE = MergeTree ORDER BY id;
CREATE MATERIALIZED VIEW ${D}_m.aa_mv TO ${D}_m.aaa_tgt AS SELECT id FROM ${D}_m.zz_v;
"
round_trip "${D}_m"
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

echo '--- a table named like a TimeSeries helper that its table does not have is dumped'
uuid=$(run "
SET enable_time_series_table = 1;
CREATE DATABASE ${D}_t;
CREATE TABLE ${D}_t.ts ENGINE = TimeSeries SETTINGS version = 12, store_time_ranges = 0;
SELECT uuid FROM system.tables WHERE database = '${D}_t' AND name = 'ts';
")
run "CREATE TABLE ${D}_t.\`.inner_id.timeranges.${uuid}\` (x UInt8) ENGINE = Memory"
round_trip "${D}_t" --enable_time_series_table=1
heads "$WORK/dump.sql" | sed "s/${uuid}/UUID/"

echo '--- a user granted only on its databases'
run "
CREATE DATABASE ${D}_p;
CREATE TABLE ${D}_p.t (x UInt8) ENGINE = Memory;
CREATE DATABASE ${D}_e;
CREATE TABLE ${D}_e.t (x UInt8) ENGINE = Memory;
CREATE USER ${D}_reader IDENTIFIED WITH no_password;
GRANT SHOW ON ${D}_p.* TO ${D}_reader;
GRANT SHOW TABLES ON ${D}_e.* TO ${D}_reader;
CREATE USER ${D}_ro IDENTIFIED WITH no_password SETTINGS readonly = 1, max_result_rows = 100000;
CREATE USER ${D}_const IDENTIFIED WITH no_password SETTINGS max_result_rows = 100000 CONST;
GRANT SHOW ON ${D}_p.* TO ${D}_ro, ${D}_const;
"
$CLICKHOUSE_CLIENT --user "${D}_reader" --dump-schema="${D}_p" > "$WORK/reader.sql" 2>/dev/null
echo "rc=$?"
heads "$WORK/reader.sql"
error $CLICKHOUSE_CLIENT --user "${D}_reader" --dump-schema="${D}_e"

echo '--- a profile result limit that a readonly user, or a constraint, keeps'
# `CLICKHOUSE_CLIENT` passes settings, which a readonly user cannot change.
for user in ro const; do
    $CLICKHOUSE_CLIENT_BINARY --host "${CLICKHOUSE_HOST}" --port "${CLICKHOUSE_PORT_TCP}" --user "${D}_$user" --dump-schema="${D}_p" \
        > "$WORK/$user.sql" 2>/dev/null
    echo "$user: rc=$? $(heads "$WORK/$user.sql" | paste -sd ' ' -)"
done

drop "${D}_a" "${D}_b" "${D}_c" "${D}_m" "${D}_u" "${D}_x,y" "${D}_t" "${D}_p" "${D}_e"
run "DROP USER ${D}_reader, ${D}_ro, ${D}_const"
rm -rf "$WORK"
