-- Tags: zookeeper
-- Tag zookeeper: the test creates a Replicated database.

-- A refresh without APPEND re-creates the target from its stored definition, column codecs included.
-- The refresh does not run with the settings of the session that created the view.

SET enable_quantized_codec = 1;
SET enable_subcolumn_codecs = 1;

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_2:Identifier} SYNC;

SELECT 'Atomic';
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic;
USE {CLICKHOUSE_DATABASE_1:Identifier};
CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 YEAR
    (vec Array(Float32) CODEC(Quantized('int8', 8)))
    ENGINE = MergeTree ORDER BY tuple() EMPTY
    AS SELECT [1, 2, 3, 4, 5, 6, 7, 8]::Array(Float32) AS vec;
SYSTEM REFRESH VIEW mv;
SYSTEM WAIT VIEW mv;
-- The second refresh re-creates the target from the definition the first one wrote.
SYSTEM REFRESH VIEW mv;
SYSTEM WAIT VIEW mv;
SELECT count(), sum(length(vec)), any(length(vec.quantized)) FROM mv;
SELECT compression_codec FROM system.columns WHERE database = currentDatabase() AND table LIKE '.inner%' AND name = 'vec';

SELECT 'TO table';
CREATE TABLE dst (vec Array(Float32) CODEC(Quantized('int8', 8))) ENGINE = MergeTree ORDER BY tuple();
CREATE MATERIALIZED VIEW mv_to REFRESH EVERY 1 YEAR TO dst EMPTY
    AS SELECT [1, 2, 3, 4, 5, 6, 7, 8]::Array(Float32) AS vec;
SYSTEM REFRESH VIEW mv_to;
SYSTEM WAIT VIEW mv_to;
SELECT count(), sum(length(vec)), any(length(vec.quantized)) FROM dst;
SELECT compression_codec FROM system.columns WHERE database = currentDatabase() AND table = 'dst' AND name = 'vec';

SELECT 'Codec declarations';
-- A subcolumn codec is stored as a declaration, and the declarations validate every column codec of the table again.
CREATE MATERIALIZED VIEW mv_decl REFRESH EVERY 1 YEAR
    (vec Array(Float32) CODEC(Quantized('int8', 8)), p Tuple(a UInt64, b String), CODEC p.a (Delta, ZSTD(1)))
    ENGINE = MergeTree ORDER BY tuple() EMPTY
    AS SELECT [1, 2, 3, 4, 5, 6, 7, 8]::Array(Float32) AS vec, (toUInt64(1), 'x') AS p;
SYSTEM REFRESH VIEW mv_decl;
SYSTEM WAIT VIEW mv_decl;
SELECT count(), sum(length(vec)), any(length(vec.quantized)), sum(p.a) FROM mv_decl;
SELECT name, compression_codec, subcolumn_codecs FROM system.columns
WHERE database = currentDatabase()
    AND table = (SELECT target_table FROM system.tables WHERE database = currentDatabase() AND name = 'mv_decl')
    AND name IN ('vec', 'p')
ORDER BY name;

SELECT 'Suspicious codec';
-- The sanity checks of a codec are another gate: a stored codec that needed allow_suspicious_codecs is not checked again.
SET allow_suspicious_codecs = 1;
CREATE MATERIALIZED VIEW mv_susp REFRESH EVERY 1 YEAR
    (x UInt64 CODEC(Delta))
    ENGINE = MergeTree ORDER BY tuple() EMPTY
    AS SELECT number AS x FROM numbers(10);
SET allow_suspicious_codecs = 0;
SYSTEM REFRESH VIEW mv_susp;
SYSTEM WAIT VIEW mv_susp;
SELECT count(), sum(x) FROM mv_susp;
SELECT compression_codec FROM system.columns
WHERE database = currentDatabase()
    AND table = (SELECT target_table FROM system.tables WHERE database = currentDatabase() AND name = 'mv_susp')
    AND name = 'x';

SELECT 'Replicated';
CREATE DATABASE {CLICKHOUSE_DATABASE_2:Identifier} ENGINE = Replicated('/clickhouse/06074_refreshable_mv_quantized_codec/{database}', 'shard1', 'replica1') FORMAT Null;
USE {CLICKHOUSE_DATABASE_2:Identifier};
CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 YEAR
    (vec Array(Float32) CODEC(Quantized('int8', 8)))
    ENGINE = ReplicatedMergeTree ORDER BY tuple() EMPTY
    AS SELECT [1, 2, 3, 4, 5, 6, 7, 8]::Array(Float32) AS vec FORMAT Null;
SYSTEM REFRESH VIEW mv;
SYSTEM WAIT VIEW mv;
SELECT count(), sum(length(vec)), any(length(vec.quantized)) FROM mv;
SELECT compression_codec FROM system.columns WHERE database = currentDatabase() AND table LIKE '.inner%' AND name = 'vec';

SELECT 'User CREATE is still gated';
USE {CLICKHOUSE_DATABASE_1:Identifier};
SET enable_quantized_codec = 0;
CREATE TABLE t_gate (vec Array(Float32) CODEC(Quantized('int8', 8))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW mv_gate REFRESH EVERY 1 YEAR
    (vec Array(Float32) CODEC(Quantized('int8', 8)))
    ENGINE = MergeTree ORDER BY tuple() EMPTY
    AS SELECT [1, 2, 3, 4, 5, 6, 7, 8]::Array(Float32) AS vec; -- { serverError BAD_ARGUMENTS }

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
DROP DATABASE {CLICKHOUSE_DATABASE_2:Identifier} SYNC;
