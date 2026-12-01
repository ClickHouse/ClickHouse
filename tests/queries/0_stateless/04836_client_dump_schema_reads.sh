#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: uses the XGBoost contrib.
# `clickhouse-client --dump-schema` orders an object after what its strings, nested table functions and `merge` read,
# and warns about what `merge` may read outside the dump.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./04836_client_dump_schema.lib
. "$CUR_DIR"/04836_client_dump_schema.lib
exec < /dev/null

# Each `aa*` object sorts before what it reads, at the same dependency level without the edge it needs. The eager
# dictionaries, the table and the materialized views fail to replay out of order.
run "
SET enable_xgboost = 1, enable_eval_table_function = 1;
CREATE DATABASE ${D}_s;
USE ${D}_s;
CREATE TABLE base (id UInt64) ENGINE = Memory;
CREATE TABLE zzz_src (id UInt64, v UInt64) ENGINE = Memory;
CREATE VIEW zzz_view AS SELECT id FROM base;
CREATE TABLE train (x Float64, y Float64) ENGINE = Memory;
CREATE DICTIONARY zzz_model (x Float64, y Float64) PRIMARY KEY x SOURCE(CLICKHOUSE(TABLE 'train')) LIFETIME(0) LAYOUT(XGBOOST(NUM_ITERATIONS 1));
CREATE TABLE aaa_xgboost (x Float64, p Float64 DEFAULT predictXGBoost('${D}_s.zzz_model', x)) ENGINE = Memory;
CREATE DICTIONARY aab_query_merge (id UInt64, v UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(QUERY 'SELECT id, v FROM merge(''${D}_s'', ''^zzz_src\$'')')) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 0);
CREATE DICTIONARY aac_expression (id UInt64, v UInt64 EXPRESSION '(SELECT max(id) FROM ${D}_s.zzz_view)') PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'base')) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 0);
CREATE DICTIONARY aad_filter (id UInt64, v UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(QUERY 'SELECT 0 AS id, 0 AS v')) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 0, filter = 'id IN (SELECT id FROM ${D}_s.zzz_src)');
CREATE DICTIONARY aae_query_filter (id UInt64, v UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(QUERY 'SELECT 0 AS id, 0 AS v SETTINGS filter = ''id IN (SELECT id FROM ${D}_s.zzz_src)''')) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 0);
CREATE VIEW aaf_remote (id UInt64) AS SELECT id FROM remote('127.0.0.2', merge('${D}_s', '^zzz_view\$'));
CREATE TABLE tgt (id UInt64) ENGINE = Memory;
CREATE MATERIALIZED VIEW aag_eval TO tgt AS SELECT id FROM base WHERE id IN (SELECT id FROM eval('SELECT id FROM zzz_view'));
CREATE MATERIALIZED VIEW zzz_mv ENGINE = Memory AS SELECT id FROM base;
CREATE MATERIALIZED VIEW aah_inner ENGINE = Memory AS SELECT s.id AS id FROM base AS s INNER JOIN merge('${D}_s', '^[.]inner_id[.]') AS t ON s.id = t.id;
CREATE DICTIONARY aai_condition (id UInt64, v UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(QUERY 'SELECT id, v FROM merge(''${D}_s'', ''^zzz_src\$'') WHERE {condition}')) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 0);
"
# A string in a string in a string is not read: `aaj_nested` comes after `zzz_src` but before `zzz_view`. An attribute
# expression binds a name without a database to `default`, so `aak_expression` comes before `zzz_view`, and
# `aal_expression` gets no warning.
run "
USE ${D}_s;
CREATE DICTIONARY aaj_nested (id UInt64, v UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(QUERY 'SELECT * FROM eval(''SELECT id, v FROM ${D}_s.zzz_src WHERE id IN (SELECT id FROM eval(''''SELECT id FROM ${D}_s.zzz_view''''))'')')) LAYOUT(FLAT()) LIFETIME(0);
CREATE DICTIONARY aak_expression (id UInt64, v UInt64 EXPRESSION (SELECT max(id) FROM zzz_view)) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'base')) LAYOUT(FLAT()) LIFETIME(0);
CREATE DICTIONARY aal_expression (id UInt64, v UInt64 EXPRESSION (SELECT max(id) FROM zzz_missing)) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'base')) LAYOUT(FLAT()) LIFETIME(0);
"

echo '--- order'
round_trip "${D}_s" --enable_xgboost=1 --enable_eval_table_function=1
heads "$WORK/dump.sql"
normalize < "$WORK/dump.err"

echo '--- what merge and Distributed may read outside the dump'
run "
CREATE DATABASE ${D}_w;
CREATE DATABASE ${D}_b;
CREATE DATABASE ${D}_c1;
CREATE DATABASE ${D}_c2;
CREATE DATABASE ${D}_c3;
CREATE DATABASE ${D}_c4;
CREATE TABLE ${D}_b.t (x UInt64) ENGINE = Memory;
CREATE VIEW ${D}_w.merge_db (x UInt64) AS SELECT x FROM merge('${D}_b', '^t\$');
CREATE VIEW ${D}_w.merge_regexp (x UInt64) AS SELECT x FROM merge(REGEXP('^${D}_(b|c[123])\$'), '^t\$');
CREATE VIEW ${D}_w.merge_regexp_wide (x UInt64) AS SELECT x FROM merge(REGEXP('^${D}_[bc]'), '^t\$');
CREATE VIEW ${D}_w.merge_computed (x UInt64) AS SELECT x FROM merge(concat('${D}', '_b'), '^t\$');
CREATE TABLE ${D}_w.dist (x UInt64) ENGINE = Distributed(default, ${D}_b, t, x);
"
$CLICKHOUSE_CLIENT --dump-schema="${D}_w" 2>&1 >/dev/null | normalize

drop "${D}_s" "${D}_w" "${D}_b" "${D}_c1" "${D}_c2" "${D}_c3" "${D}_c4"
rm -rf "$WORK"
