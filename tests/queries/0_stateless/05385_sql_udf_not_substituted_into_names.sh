#!/usr/bin/env bash
# A SQL UDF replaces function calls, but not the name of a statistics type, codec, index type, engine or aggregate
# function.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# SQL UDFs are server-global, so the names carry the test database.
F="udf_f_05385_${CLICKHOUSE_DATABASE}"
G="udf_g_05385_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -m -q "
CREATE FUNCTION $F AS (x) -> 2;
CREATE FUNCTION $G AS (x) -> Memory();

CREATE TABLE t_stat (c Int64 STATISTICS($F(2), tdigest)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError INCORRECT_QUERY }
CREATE TABLE t_codec (c Int64 CODEC($F(2))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError UNKNOWN_CODEC }
CREATE TABLE t_codec_fa (c Int64 CODEC(firstapplicable(multiple($F(2)), LZ4))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError UNKNOWN_CODEC }
CREATE TABLE t_index (c Int64, INDEX i c TYPE $F(2) GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple(); -- { serverError INCORRECT_QUERY }
CREATE TABLE t_proj (c Int64, PROJECTION p INDEX c TYPE $F(2)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError INCORRECT_QUERY }
CREATE TABLE t_engine (c Int64) ENGINE = $G(1); -- { serverError UNKNOWN_STORAGE }
CREATE TABLE t_agg (c AggregateFunction($F(2), UInt64)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError UNKNOWN_AGGREGATE_FUNCTION }
CREATE TABLE t_sagg (c SimpleAggregateFunction($F(2), UInt64)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError UNKNOWN_AGGREGATE_FUNCTION }

CREATE TABLE t (c Int64) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t ADD STATISTICS c TYPE $F(2); -- { serverError INCORRECT_QUERY }
ALTER TABLE t MODIFY COLUMN c Int64 STATISTICS($F(2)); -- { serverError INCORRECT_QUERY }
ALTER TABLE t MODIFY COLUMN c Int64 CODEC(FirstApplicable($F(2), LZ4)); -- { serverError UNKNOWN_CODEC }

-- Expressions, lambda bodies and the arguments of a name are still substituted.
CREATE TABLE t_ok
(
    c Int64 DEFAULT $F(1) STATISTICS(tdigest),
    l Array(UInt8) DEFAULT arrayMap(x -> $F(x), [1]),
    a AggregateFunction(uniqUpTo($F(1)), UInt8),
    z UInt64 CODEC(FirstApplicable(Multiple(Delta, ZSTD($F(1))), LZ4)),
    INDEX i c TYPE set($F(1)) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple();
SELECT name, default_expression, type FROM system.columns WHERE database = currentDatabase() AND table = 't_ok' ORDER BY position;
SELECT compression_codec FROM system.columns WHERE database = currentDatabase() AND table = 't_ok' AND name = 'z';
SELECT type_full FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_ok';

DROP TABLE t;
DROP TABLE t_ok;
DROP FUNCTION $F;
DROP FUNCTION $G;
"

# UDFs with the names of existing objects would affect concurrent tests on the server.
$CLICKHOUSE_LOCAL --multiquery "
CREATE FUNCTION MergeTree AS (x) -> x;
CREATE FUNCTION ZSTD AS (x) -> x;
CREATE FUNCTION minmax AS (x) -> x;
CREATE FUNCTION tdigest AS (x) -> x;
CREATE FUNCTION uniqUpToIf AS (x) -> x;
CREATE FUNCTION numbers AS (x) -> x;
CREATE FUNCTION lambda AS (a, b) -> arrayJoin([b]);
CREATE FUNCTION h AS (x) -> x < SOME([6]);

CREATE TABLE t
(
    c UInt8 CODEC(ZSTD(3)) STATISTICS(tdigest),
    a AggregateFunction(uniqUpToIf(10), UInt8, UInt8),
    s UInt8 DEFAULT 5 < SOME([6]),
    w Array(UInt8) DEFAULT arrayMap(lambda(tuple(x), x + 1), [1]),
    b UInt8 DEFAULT h(5),
    INDEX i c TYPE minmax
)
ENGINE = MergeTree ORDER BY tuple();
SELECT name, default_expression FROM system.columns WHERE table = 't' AND default_expression != '' ORDER BY position;

INSERT INTO t (c) VALUES (5), (7);
CREATE ROW POLICY p ON t USING c < SOME([6]) TO ALL;
SELECT c FROM t;

CREATE TABLE t_tf AS numbers(3);
SELECT count() FROM t_tf;
"
