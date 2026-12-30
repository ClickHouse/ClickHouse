#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# RENAME DATABASE in clickhouse-local. The server cases are in 05342 and 05344.

echo "-- clickhouse-local, a view in the default (Overlay) database"
LOCAL_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_local"
rm -rf "${LOCAL_DIR}"
${CLICKHOUSE_LOCAL} --path "${LOCAL_DIR}" -m -q "
    CREATE DATABASE a ENGINE = Atomic;
    CREATE TABLE a.t (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE default.d (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE VIEW default.v AS SELECT x FROM a.t;
    CREATE MATERIALIZED VIEW default.mv TO default.d AS SELECT x FROM a.t;
    RENAME DATABASE a TO b;
    INSERT INTO b.t VALUES (1);
    SELECT count() FROM default.v;
    SELECT count() FROM default.d;
"
${CLICKHOUSE_LOCAL} --path "${LOCAL_DIR}" -m -q "
    INSERT INTO b.t VALUES (2);
    SELECT count() FROM default.v;
    SELECT count() FROM default.d;
    SELECT countIf(create_table_query LIKE '% a.%') FROM system.tables WHERE database = 'default' AND name IN ('v', 'mv');
"
rm -rf "${LOCAL_DIR}"

echo "-- views that are deeper than the parser limits of the server"
# The command line sets the limits of the server, and the session raises its own limits to create the views.
DEEP="$(printf 'abs(%.0s' {1..20})x$(printf ')%.0s' {1..20})"
for owner in default ext; do
    ${CLICKHOUSE_LOCAL} --path "${LOCAL_DIR}" --max_parser_depth 30 -m -q "
        CREATE DATABASE a ENGINE = Atomic;
        CREATE DATABASE ext ENGINE = Atomic;
        CREATE TABLE a.t (x UInt64) ENGINE = MergeTree ORDER BY x;
        CREATE TABLE ${owner}.target (y UInt64) ENGINE = MergeTree ORDER BY y;
        SET max_parser_depth = 1000;
        CREATE VIEW ${owner}.v (y UInt64) AS SELECT ${DEEP} AS y FROM a.t;
        CREATE MATERIALIZED VIEW ${owner}.mv TO ${owner}.target (y UInt64) AS SELECT ${DEEP} AS y FROM a.t;
        CREATE VIEW ${owner}.unrelated (y UInt64) AS SELECT ${DEEP} AS y FROM ${owner}.target;
        DETACH TABLE ${owner}.unrelated;
        SET max_parser_depth = 30;
        RENAME DATABASE a TO b;
        INSERT INTO b.t VALUES (1);
        SELECT '${owner}.v', y FROM ${owner}.v;
        SELECT '${owner}.target', y FROM ${owner}.target;
        DETACH TABLE ${owner}.v;
        RENAME DATABASE b TO c;
    " 2> "${LOCAL_DIR}.err"
    # The stored definition of the detached view has the new name.
    sed -n -e "s/.*\(detached table [a-z.]* refers to it\).*/\1/p; t" -e "/Code: /p" "${LOCAL_DIR}.err"
    rm -rf "${LOCAL_DIR}" "${LOCAL_DIR}.err"
done

echo "-- table function arguments that the rename cannot rewrite"
# Each refusal names the first affected view, so dropping it shows the next one. Any other error is printed as is.
# The selector views declare their columns, so creating them does not parse the PromQL selector (no ANTLR4 in the fast-test build).
${CLICKHOUSE_LOCAL} --path "${LOCAL_DIR}" --allow_experimental_time_series_table=1 --ignore-error -m -q "
    CREATE DATABASE f ENGINE = Atomic;
    CREATE DATABASE ext ENGINE = Atomic;
    CREATE TABLE f.t (x UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO f.t VALUES (1);
    CREATE DICTIONARY f.d (x UInt64) PRIMARY KEY x SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0);
    CREATE VIEW f.p AS SELECT {n:UInt64} AS x;
    CREATE TABLE f.ts ENGINE = TimeSeries;
    CREATE VIEW ext.index_v AS SELECT x FROM loop(mergeTreeIndex(f, t)) LIMIT 1;
    CREATE VIEW ext.loop_v AS SELECT * FROM loop('f', 't') LIMIT 1;
    CREATE VIEW ext.qualified_loop_v AS SELECT * FROM loop(f.t) LIMIT 1;
    CREATE VIEW ext.quoted_dictionary_v AS SELECT * FROM dictionary(\`f.d\`);
    CREATE VIEW ext.quoted_loop_v AS SELECT * FROM loop(\`f.t\`) LIMIT 1;
    CREATE VIEW ext.remote_loop_v (x UInt64) AS SELECT x FROM remote('127.0.0.2', (SELECT 'ext' FROM loop('f', 't') LIMIT 1), 't');
    CREATE VIEW ext.ts_literal_v AS SELECT count() AS n FROM timeSeriesSamples('f.ts');
    CREATE VIEW ext.ts_selector_named_qualified_v (n UInt64) AS SELECT count() AS n FROM timeSeriesSelector(selector = 'm', table = 'f.ts');
    CREATE VIEW ext.ts_selector_named_v (n UInt64) AS SELECT count() AS n FROM timeSeriesSelector(database = 'f', table = 'ts', selector = 'm');
    CREATE VIEW ext.ts_selector_qualified_v (n UInt64) AS SELECT count() AS n FROM timeSeriesSelector(f.ts, 'm', min_time = 0, return_columns = 'samples');
    CREATE VIEW ext.ts_selector_v (n UInt64) AS SELECT count() AS n FROM timeSeriesSelector('f', 'ts', 'm');
    CREATE VIEW ext.ts_selector_other_v (n UInt64) AS SELECT count() AS n FROM timeSeriesSelector(database = 'ext', table = 'f.ts', selector = 'f');
    CREATE VIEW ext.param_v AS SELECT * FROM f.p(n = 1);
    CREATE VIEW ext.file_v AS SELECT * FROM file('f', 'CSV', 'x UInt64');
    RENAME DATABASE f TO g;
    DROP VIEW ext.index_v;
    RENAME DATABASE f TO g;
    DROP VIEW ext.loop_v;
    RENAME DATABASE f TO g;
    DROP VIEW ext.qualified_loop_v;
    RENAME DATABASE f TO g;
    DROP VIEW ext.quoted_dictionary_v;
    RENAME DATABASE f TO g;
    DROP VIEW ext.quoted_loop_v;
    RENAME DATABASE f TO g;
    DROP VIEW ext.remote_loop_v;
    RENAME DATABASE f TO g;
    DROP VIEW ext.ts_literal_v;
    RENAME DATABASE f TO g;
    DROP VIEW ext.ts_selector_named_qualified_v;
    RENAME DATABASE f TO g;
    DROP VIEW ext.ts_selector_named_v;
    RENAME DATABASE f TO g;
    DROP VIEW ext.ts_selector_qualified_v;
    RENAME DATABASE f TO g;
    DROP VIEW ext.ts_selector_v;
    RENAME DATABASE f TO \`g.dot\`;
    SELECT * FROM ext.param_v;
    RENAME DATABASE f TO g;
    SELECT * FROM ext.param_v;
" > "${LOCAL_DIR}.out" 2> "${LOCAL_DIR}.err"
sed -n -e "s/.*because ext\.\([a-z_]*\) refers to it in a table function.*(\([A-Z_]*\)).*/\1: \2/p; t" -e "/Code: /p" "${LOCAL_DIR}.err"
cat "${LOCAL_DIR}.out"
rm -rf "${LOCAL_DIR}" "${LOCAL_DIR}.out" "${LOCAL_DIR}.err"

echo "-- a parameterized view call and a dictionary name that are one quoted name or string"
# \`a.own\` is a view of ext, and \`a.p\` is the view p of the renamed database.
${CLICKHOUSE_LOCAL} --path "${LOCAL_DIR}" --ignore-error -m -q "
    CREATE DATABASE a ENGINE = Atomic;
    CREATE DATABASE ext ENGINE = Atomic;
    USE ext;
    CREATE VIEW \`a.own\` AS SELECT {n:UInt64} AS x;
    CREATE VIEW \`b.own\` AS SELECT {n:UInt64} + 100 AS x;
    CREATE VIEW a.p AS SELECT {n:UInt64} + 1 AS x;
    CREATE TABLE c (cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY cid;
    INSERT INTO c VALUES (0, [0, 0]), (9, [10, 10]);
    CREATE DICTIONARY a.d (cid UInt64, vec Array(Float32)) PRIMARY KEY cid SOURCE(CLICKHOUSE(TABLE 'c' DB 'ext')) LAYOUT(FLAT()) LIFETIME(0);
    CREATE VIEW own_v AS SELECT x FROM \`a.own\`(n = 7);
    CREATE VIEW p_v AS SELECT x FROM \`a.p\`(n = 7);
    CREATE VIEW centroid_v AS SELECT assignCentroid([8., 8.], 'a.d') AS x;
    CREATE VIEW centroid_header_v AS SELECT assignCentroid([8., 8.], 'a.d');
    CREATE VIEW centroid_array_v AS WITH CAST(tuple([[0., 0.], [10., 10.]]), 'Tuple(vec Array(Array(Float64)))') AS a SELECT assignCentroid([8., 8.], a.vec) AS x;
    RENAME DATABASE a TO b;
    DROP VIEW centroid_header_v;
    RENAME DATABASE a TO b;
    SELECT (SELECT x FROM own_v), (SELECT x FROM p_v), (SELECT x FROM centroid_v), (SELECT x FROM centroid_array_v);
" 2>&1 | grep -o -E "the names in ext.centroid_header_v|^[0-9].*|^Code.*UNKNOWN.*"
${CLICKHOUSE_LOCAL} --path "${LOCAL_DIR}" -m -q "USE ext; SELECT (SELECT x FROM own_v), (SELECT x FROM p_v), (SELECT x FROM centroid_v), (SELECT x FROM centroid_array_v)"
rm -rf "${LOCAL_DIR}"

echo "-- the right side of IN is a column, or becomes one with the new name"
# Each view still reads what it read before the refused rename. The last two name no column, so the rename succeeds.
${CLICKHOUSE_LOCAL} --path "${LOCAL_DIR}" --ignore-error -m -q "
    CREATE DATABASE a ENGINE = Atomic;
    CREATE DATABASE ext ENGINE = Atomic;
    CREATE TABLE a.arr (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE a.z (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE a.j (k UInt64, v UInt64) ENGINE = Join(ANY, LEFT, k);
    INSERT INTO a.arr VALUES (5);
    INSERT INTO a.j VALUES (1, 5);
    CREATE TABLE ext.a (arr Array(UInt64), n Nested(z UInt64)) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE ext.nested (a Nested(z UInt64)) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE ext.other (a UInt64) ENGINE = MergeTree ORDER BY a;
    INSERT INTO ext.a VALUES ([1], [1]);
    INSERT INTO ext.nested VALUES ([1]);
    INSERT INTO ext.other VALUES (5), (6);
    CREATE VIEW ext.alias_v AS SELECT 1 IN a.arr AS r FROM (SELECT [1] AS arr) AS a;
    CREATE VIEW ext.cte_v AS WITH a AS (SELECT [1] AS arr) SELECT 1 IN a.arr AS r FROM a;
    CREATE VIEW ext.function_v AS SELECT 1 IN a.y AS r FROM values('\`a.y\` Array(UInt64)', [1]);
    CREATE VIEW ext.lambda_v AS SELECT arrayMap(a -> 1 IN a.arr, [tuple([1])::Tuple(arr Array(UInt64))]) AS r;
    CREATE VIEW ext.nested_v AS SELECT 1 IN a.z AS r FROM (SELECT * FROM ext.nested);
    CREATE VIEW ext.new_alias_v AS SELECT 1 IN a.arr AS r FROM (SELECT [1] AS arr) AS b;
    CREATE VIEW ext.path_v AS SELECT 1 IN a.n.z AS r FROM ext.a;
    CREATE VIEW ext.table_v AS SELECT 1 IN a.arr AS r FROM ext.a;
    CREATE VIEW ext.set_v AS WITH a AS (SELECT 1) SELECT joinGet('a.j', 'v', 1::UInt64) AS r WHERE 1 IN a;
    CREATE VIEW ext.unambiguous_v AS SELECT a AS r FROM ext.other WHERE a IN a.arr;
    RENAME DATABASE a TO b;
    SELECT 'alias_v', r FROM ext.alias_v;
    DROP VIEW ext.alias_v;
    RENAME DATABASE a TO b;
    SELECT 'cte_v', r FROM ext.cte_v;
    DROP VIEW ext.cte_v;
    RENAME DATABASE a TO b;
    SELECT 'function_v', r FROM ext.function_v;
    DROP VIEW ext.function_v;
    RENAME DATABASE a TO b;
    SELECT 'lambda_v', r FROM ext.lambda_v;
    DROP VIEW ext.lambda_v;
    RENAME DATABASE a TO b;
    SELECT 'nested_v', r FROM ext.nested_v;
    DROP VIEW ext.nested_v;
    RENAME DATABASE a TO b;
    SELECT 'new_alias_v', r FROM ext.new_alias_v;
    DROP VIEW ext.new_alias_v;
    RENAME DATABASE a TO b;
    SELECT 'path_v', r FROM ext.path_v;
    DROP VIEW ext.path_v;
    RENAME DATABASE a TO b;
    SELECT 'table_v', r FROM ext.table_v;
    DROP VIEW ext.table_v;
    RENAME DATABASE a TO b;
    SELECT 'set_v', r FROM ext.set_v;
    SELECT 'unambiguous_v', r FROM ext.unambiguous_v;
    EXISTS DATABASE b;
" > "${LOCAL_DIR}.out" 2> "${LOCAL_DIR}.err"
sed -n -e "s/.*the names in ext\.\([a-z_]*\) refer to: an alias or a column.*(\([A-Z_]*\)).*/\1: \2/p; t" -e "/Code: /p" "${LOCAL_DIR}.err"
cat "${LOCAL_DIR}.out"
rm -rf "${LOCAL_DIR}" "${LOCAL_DIR}.out" "${LOCAL_DIR}.err"

echo "-- a TimeSeries table of a newer version is not altered"
# Only a stored definition can have a newer version, so the stored definition of a table of version 9 is edited.
${CLICKHOUSE_LOCAL} --path "${LOCAL_DIR}" --allow_experimental_time_series_table=1 -m -q "
    CREATE DATABASE a ENGINE = Atomic;
    CREATE DATABASE ext ENGINE = Atomic;
    CREATE TABLE a.samples (id UInt64, timestamp DateTime64(3), value Float64) ENGINE = MergeTree ORDER BY (id, timestamp);
    CREATE TABLE ext.ts_future ENGINE = TimeSeries SETTINGS version = 9 SAMPLES a.samples;
"
sed -i 's/^SETTINGS version = 9,/SETTINGS version = 999,/' "${LOCAL_DIR}/metadata/ext/ts_future.sql"
${CLICKHOUSE_LOCAL} --path "${LOCAL_DIR}" -q "RENAME DATABASE a TO b" 2>&1 | grep -o -m1 "INCOMPATIBLE_SCHEMA"
rm -rf "${LOCAL_DIR}"
