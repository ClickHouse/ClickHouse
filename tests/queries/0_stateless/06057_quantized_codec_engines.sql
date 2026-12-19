-- Tags: memory-engine, log-engine

SET enable_quantized_codec = 1;

CREATE TABLE t_mt (id UInt32, vec Array(Float32) CODEC(Quantized('product', 8, 2, 4))) ENGINE = MergeTree ORDER BY id;

CREATE TABLE t_memory (id UInt32, vec Array(Float32) CODEC(Quantized('product', 8, 2, 4))) ENGINE = Memory; -- { serverError ILLEGAL_COLUMN }
CREATE MATERIALIZED VIEW t_mv_memory (id UInt32, vec Array(Float32) CODEC(Quantized('product', 8, 2, 4))) ENGINE = Memory AS SELECT id, vec FROM t_mt; -- { serverError ILLEGAL_COLUMN }
CREATE TEMPORARY TABLE t_temporary (vec Array(Float32) CODEC(Quantized('int8', 8))); -- { serverError ILLEGAL_COLUMN }

CREATE TABLE t_memory (id UInt32, vec Array(Float32)) ENGINE = Memory;
ALTER TABLE t_memory MODIFY COLUMN vec CODEC(Quantized('int8', 8)); -- { serverError ILLEGAL_COLUMN }
ALTER TABLE t_memory ADD COLUMN vec2 Array(Float32) CODEC(Quantized('int8', 8)); -- { serverError ILLEGAL_COLUMN }
CREATE MATERIALIZED VIEW t_mv_to_memory TO t_memory (id UInt32, vec Array(Float32) CODEC(Quantized('product', 8, 2, 4))) AS SELECT id, vec FROM t_mt; -- { serverError ILLEGAL_COLUMN }
CREATE MATERIALIZED VIEW t_rmv_to_memory REFRESH EVERY 1 YEAR APPEND TO t_memory (id UInt32, vec Array(Float32) CODEC(Quantized('product', 8, 2, 4))) EMPTY AS SELECT id, vec FROM t_mt; -- { serverError ILLEGAL_COLUMN }

-- These tables read the codes from a MergeTree table.
CREATE TABLE t_distributed AS t_mt ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_mt);
CREATE TABLE t_remote AS t_mt ENGINE = Remote('127.0.0.1', currentDatabase(), t_mt);
CREATE TABLE t_merge AS t_mt ENGINE = Merge(currentDatabase(), '^t_mt$');
CREATE TABLE t_null AS t_mt ENGINE = Null;
CREATE VIEW t_view AS SELECT * FROM t_mt;
CREATE TABLE t_merge_function AS merge(currentDatabase(), '^t_mt$');
CREATE TABLE t_alias ENGINE = Alias('t_mt');
CREATE MATERIALIZED VIEW t_mv (id UInt32, vec Array(Float32) CODEC(Quantized('product', 8, 2, 4))) ENGINE = MergeTree ORDER BY id AS SELECT id, vec FROM t_mt;

-- An engine that doesn't apply column codecs gets the copied columns without them.
CREATE TABLE t_stripelog AS t_mt ENGINE = StripeLog;
CREATE TABLE t_join AS t_mt ENGINE = Join(ANY, LEFT, id);
-- So does a column that inherits the type of a column with the codec.
CREATE TABLE t_mt_inherited (id UInt32, vec Array(Float32) CODEC(Quantized('product', 8, 2, 4)), a ALIAS vec, m MATERIALIZED vec) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_stripelog_inherited AS t_mt_inherited ENGINE = StripeLog;

INSERT INTO t_mt SELECT number, arrayMap(j -> toFloat32(number * 100 + j + 1), range(8)) FROM numbers(16);
SELECT count(), min(length(vec.quantized)) FROM t_distributed;
SELECT count(), min(length(vec.quantized)) FROM t_merge;
SELECT count(), min(length(vec.quantized)) FROM t_alias;
SELECT count(), min(length(vec.quantized)) FROM t_mv;

INSERT INTO t_stripelog SELECT * FROM t_mt;
SELECT count(), min(length(vec)) FROM t_stripelog;
SELECT vec.quantized FROM t_stripelog; -- { serverError UNKNOWN_IDENTIFIER }
SELECT table, name, compression_codec = '' FROM system.columns WHERE database = currentDatabase() AND table IN ('t_stripelog', 't_join') AND name = 'vec' ORDER BY table;

INSERT INTO t_stripelog_inherited SELECT * FROM t_mt;
SELECT count(), min(length(a)), min(length(m)) FROM t_stripelog_inherited;
SELECT m.quantized FROM t_stripelog_inherited; -- { serverError UNKNOWN_IDENTIFIER }

DROP TABLE t_stripelog_inherited;
DROP TABLE t_mt_inherited;
DROP TABLE t_join;
DROP TABLE t_stripelog;

DROP TABLE t_mv;
DROP TABLE t_alias;
DROP TABLE t_merge_function;
DROP TABLE t_view;
DROP TABLE t_null;
DROP TABLE t_merge;
DROP TABLE t_remote;
DROP TABLE t_distributed;
DROP TABLE t_memory;
DROP TABLE t_mt;
