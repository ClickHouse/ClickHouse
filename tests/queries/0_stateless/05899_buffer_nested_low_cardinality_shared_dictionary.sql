-- An empty LowCardinality column nested in an Array or a Variant adopts the shared dictionary of a block read
-- from a Wide part, so the block in the Buffer gets smaller after the insert.

-- Both inserts of a table have to stay in its buffer. With parallel replicas an `INSERT ... SELECT` can run on another
-- replica, where it has another identity, and the rows of another identity are flushed first: here into the `Null` table.
SET parallel_distributed_insert_select = 0;

DROP TABLE IF EXISTS t_buffer_lc_array;
DROP TABLE IF EXISTS t_buffer_lc_array_src;
DROP TABLE IF EXISTS t_buffer_lc_variant;
DROP TABLE IF EXISTS t_buffer_lc_variant_src;
DROP TABLE IF EXISTS t_buffer_lc_null;

CREATE TABLE t_buffer_lc_null (a Array(LowCardinality(Nullable(String))), v Variant(LowCardinality(UUID), UInt64)) ENGINE = Null;

CREATE TABLE t_buffer_lc_array_src (a Array(LowCardinality(Nullable(String))))
ENGINE = MergeTree ORDER BY tuple() SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_buffer_lc_array_src VALUES (['x']);

CREATE TABLE t_buffer_lc_array (a Array(LowCardinality(Nullable(String))))
ENGINE = Buffer(currentDatabase(), t_buffer_lc_null, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
INSERT INTO t_buffer_lc_array VALUES ([]);
INSERT INTO t_buffer_lc_array SELECT a FROM t_buffer_lc_array_src;
SELECT a FROM t_buffer_lc_array ORDER BY length(a);

CREATE TABLE t_buffer_lc_variant_src (v Variant(LowCardinality(UUID), UInt64))
ENGINE = MergeTree ORDER BY tuple() SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_buffer_lc_variant_src SELECT toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0')::LowCardinality(UUID)::Variant(LowCardinality(UUID), UInt64);

CREATE TABLE t_buffer_lc_variant (v Variant(LowCardinality(UUID), UInt64))
ENGINE = Buffer(currentDatabase(), t_buffer_lc_null, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
INSERT INTO t_buffer_lc_variant SELECT toUInt64(1)::Variant(LowCardinality(UUID), UInt64);
INSERT INTO t_buffer_lc_variant SELECT v FROM t_buffer_lc_variant_src;
SELECT v, variantType(v) FROM t_buffer_lc_variant ORDER BY variantType(v);

DROP TABLE t_buffer_lc_array;
DROP TABLE t_buffer_lc_array_src;
DROP TABLE t_buffer_lc_variant;
DROP TABLE t_buffer_lc_variant_src;
DROP TABLE t_buffer_lc_null;
