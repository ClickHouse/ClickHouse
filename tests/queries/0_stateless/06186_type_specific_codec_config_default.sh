#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A codec applicable only to some data types (`FPC`) as the `<merge_tree>` config default `default_compression_codec`:
# CREATE rejects it, in both syntaxes, but a table that uses it without storing it still loads at startup.

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"

function local_with_fpc_default()
{
    $CLICKHOUSE_LOCAL --path "$dir" "$@" -- --merge_tree.default_compression_codec=FPC
}

local_with_fpc_default --allow_suspicious_codecs 0 --query "CREATE TABLE t (f Float64) ENGINE = MergeTree ORDER BY tuple()" 2>&1 \
    | grep -o -m1 'BAD_ARGUMENTS'
local_with_fpc_default --allow_suspicious_codecs 1 --query "CREATE TABLE t (f Float64) ENGINE = MergeTree ORDER BY tuple()"
local_with_fpc_default --query "INSERT INTO t SELECT number / 4 FROM numbers(1000)"
local_with_fpc_default --query "SELECT count(), sum(f) FROM t"
local_with_fpc_default --query "SELECT default_compression_codec FROM system.parts WHERE database = 'default' AND table = 't' AND active"

# The legacy syntax takes the config default as well.
local_with_fpc_default --allow_suspicious_codecs 0 --allow_deprecated_syntax_for_merge_tree 1 \
    --query "CREATE TABLE legacy (d Date, s String) ENGINE = MergeTree(d, d, 8192)" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
local_with_fpc_default --allow_suspicious_codecs 1 --allow_deprecated_syntax_for_merge_tree 1 \
    --query "CREATE TABLE legacy (d Date, s String) ENGINE = MergeTree(d, d, 8192)"
local_with_fpc_default --query "SELECT count() FROM legacy"

# A refresh of a refreshable materialized view recreates its target from the stored definition. Tables stored with
# such a codec as the config default, an explicit default or a TTL recompression codec, or with a codec that needed
# a setting at CREATE, are refreshed after a restart.
local_with_fpc_default --allow_suspicious_codecs 1 --allow_suspicious_ttl_expressions 1 --enable_t64_codec_mask_variants 1 --multiquery --query "
    CREATE DATABASE rmv ENGINE = Atomic;
    CREATE TABLE rmv.config_default (f Float64) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE rmv.explicit_default (f Float64) ENGINE = MergeTree ORDER BY tuple() SETTINGS default_compression_codec = 'FPC';
    CREATE TABLE rmv.ttl (d Date, x UInt64) ENGINE = MergeTree ORDER BY tuple()
        TTL d + INTERVAL 1 DAY RECOMPRESS CODEC(T64, LZ4) SETTINGS default_compression_codec = 'LZ4';
    CREATE TABLE rmv.gated (x UInt64 CODEC(T64('byte_mask'), LZ4)) ENGINE = MergeTree ORDER BY tuple()
        SETTINGS default_compression_codec = 'LZ4';
    CREATE MATERIALIZED VIEW rmv.config_default_mv REFRESH EVERY 1 YEAR SETTINGS refresh_retries = 0
        TO rmv.config_default EMPTY AS SELECT toFloat64(number) AS f FROM numbers(10);
    CREATE MATERIALIZED VIEW rmv.explicit_default_mv REFRESH EVERY 1 YEAR SETTINGS refresh_retries = 0
        TO rmv.explicit_default EMPTY AS SELECT toFloat64(number) AS f FROM numbers(10);
    CREATE MATERIALIZED VIEW rmv.ttl_mv REFRESH EVERY 1 YEAR SETTINGS refresh_retries = 0
        TO rmv.ttl EMPTY AS SELECT toDate('2100-01-01') AS d, number AS x FROM numbers(10);
    CREATE MATERIALIZED VIEW rmv.gated_mv REFRESH EVERY 1 YEAR SETTINGS refresh_retries = 0
        TO rmv.gated EMPTY AS SELECT number AS x FROM numbers(10);
    CREATE TABLE rmv.ratio (r Float64) ENGINE = MergeTree ORDER BY tuple();
    CREATE MATERIALIZED VIEW rmv.ratio_mv REFRESH EVERY 1 YEAR SETTINGS refresh_retries = 0
        TO rmv.ratio EMPTY AS SELECT estimateCompressionRatio('T64(\\'byte_mask\\')')(number) AS r FROM numbers(10);
    INSERT INTO rmv.config_default VALUES (11);
    INSERT INTO rmv.explicit_default VALUES (11);
    INSERT INTO rmv.ttl VALUES ('2100-01-01', 11);
    INSERT INTO rmv.gated VALUES (11);"
for table in config_default explicit_default ttl gated
do
    local_with_fpc_default --multiquery --query "
        SYSTEM REFRESH VIEW rmv.${table}_mv;
        SYSTEM WAIT VIEW rmv.${table}_mv;
        SELECT '${table}', count() FROM rmv.${table};
        SELECT default_compression_codec FROM system.parts WHERE database = 'rmv' AND table = '${table}' AND active;"
done
local_with_fpc_default --query "SELECT engine_full LIKE '%RECOMPRESS CODEC(T64, LZ4)%' FROM system.tables WHERE database = 'rmv' AND name = 'ttl'"
# The query of the view is still checked against the settings of the refresh.
local_with_fpc_default --multiquery --query "SYSTEM REFRESH VIEW rmv.ratio_mv; SYSTEM WAIT VIEW rmv.ratio_mv;" 2>&1 \
    | grep -o -m1 'enable_t64_codec_mask_variants'

# `T64` cannot compress without a data type, so as the config default of the marks codec it is rejected at CREATE. The tables
# that take it from the config still load, a refresh still recreates its target, and a backup of such a table is restored.
function local_with_t64_marks()
{
    $CLICKHOUSE_LOCAL --path "$dir" "$@" -- --merge_tree.marks_compression_codec=T64 --merge_tree.compress_marks=0
}

local_with_t64_marks --allow_suspicious_codecs 1 --query "CREATE TABLE t64_marks (x UInt64) ENGINE = MergeTree ORDER BY x" 2>&1 \
    | grep -o -m1 'BAD_ARGUMENTS'
local_with_t64_marks --multiquery --query "SYSTEM REFRESH VIEW rmv.gated_mv; SYSTEM WAIT VIEW rmv.gated_mv; SELECT count() FROM rmv.gated;"
local_with_t64_marks --multiquery --query "
    BACKUP TABLE t TO Memory('b') FORMAT Null;
    RESTORE TABLE t AS restored FROM Memory('b') FORMAT Null;
    SELECT 'restored', count() FROM restored;"

rm -rf "$dir"
