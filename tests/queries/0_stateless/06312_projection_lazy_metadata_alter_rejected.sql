-- A `MODIFY COLUMN` that changes only the metadata, as a type hint of `JSON` with `enable_json_lazy_type_hints` or a new field of a
-- named `Tuple` with `allow_metadata_only_named_tuple_alter`, does not rebuild a projection that computes from the column, so it is
-- rejected. Without the setting, the mutation of the `ALTER` rebuilds the projection.
-- https://github.com/ClickHouse/ClickHouse/issues/127952

DROP TABLE IF EXISTS t_json;
DROP TABLE IF EXISTS t_tuple;
DROP TABLE IF EXISTS t_allowed;
DROP TABLE IF EXISTS t_default;
DROP TABLE IF EXISTS t_stored;

SELECT '--- JSON';
CREATE TABLE t_json (id UInt64, j JSON(a String), PROJECTION p (SELECT id, sum(length(toJSONString(j))) AS s GROUP BY id))
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_json SELECT number, '{"a":"0001"}' FROM numbers(3);
ALTER TABLE t_json MODIFY COLUMN j JSON(a UInt64) SETTINGS enable_json_lazy_type_hints = 1; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_json MODIFY COLUMN j JSON(a UInt64) SETTINGS enable_json_lazy_type_hints = 0, mutations_sync = 2;
SELECT groupArray(s) FROM (SELECT sum(length(toJSONString(j))) AS s FROM t_json GROUP BY id ORDER BY id)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT groupArray(s) FROM (SELECT sum(length(toJSONString(j))) AS s FROM t_json GROUP BY id ORDER BY id) SETTINGS optimize_use_projections = 0;

SELECT '--- Tuple';
CREATE TABLE t_tuple (id UInt64, t Tuple(a String), PROJECTION p (SELECT id, sum(length(toJSONString(t))) AS s GROUP BY id))
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_tuple SELECT number, tuple('x') FROM numbers(3);
ALTER TABLE t_tuple MODIFY COLUMN t Tuple(a String, b UInt8) SETTINGS allow_metadata_only_named_tuple_alter = 1; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_tuple MODIFY COLUMN t Tuple(a String, b UInt8) SETTINGS allow_metadata_only_named_tuple_alter = 0, mutations_sync = 2;
SELECT groupArray(s) FROM (SELECT sum(length(toJSONString(t))) AS s FROM t_tuple GROUP BY id ORDER BY id)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT groupArray(s) FROM (SELECT sum(length(toJSONString(t))) AS s FROM t_tuple GROUP BY id ORDER BY id) SETTINGS optimize_use_projections = 0;

-- A projection that reads a column computed from the default of a part that does not store it, with the new type.
SELECT '--- DEFAULT';
CREATE TABLE t_default (id UInt64, x Tuple(a String))
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_default SELECT number, tuple('x') FROM numbers(3);
ALTER TABLE t_default ADD COLUMN h UInt64 DEFAULT length(toJSONString(x));
ALTER TABLE t_default ADD PROJECTION p (SELECT id, sum(h) AS s GROUP BY id);
ALTER TABLE t_default MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE t_default MODIFY COLUMN x Tuple(a String, b UInt8) SETTINGS allow_metadata_only_named_tuple_alter = 1; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_default MODIFY COLUMN x Tuple(a String, b UInt8) SETTINGS allow_metadata_only_named_tuple_alter = 0, mutations_sync = 2;
SELECT groupArray(s) FROM (SELECT sum(h) AS s FROM t_default GROUP BY id ORDER BY id) SETTINGS force_optimize_projection = 1;
SELECT groupArray(s) FROM (SELECT sum(h) AS s FROM t_default GROUP BY id ORDER BY id) SETTINGS optimize_use_projections = 0;

-- A projection that stores the column as is, for a part written before the column: the part takes the default of the new type.
SELECT '--- stored';
CREATE TABLE t_stored (id UInt64)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_stored SELECT number FROM numbers(3);
ALTER TABLE t_stored ADD COLUMN j JSON(a String);
ALTER TABLE t_stored ADD PROJECTION p (SELECT id, j ORDER BY id);
ALTER TABLE t_stored MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE t_stored MODIFY COLUMN j JSON(a Nullable(String)) SETTINGS enable_json_lazy_type_hints = 1; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_stored MODIFY COLUMN j JSON(a Nullable(String)) SETTINGS enable_json_lazy_type_hints = 0, mutations_sync = 2;
SELECT groupArray(toJSONString(j)) FROM (SELECT j FROM t_stored WHERE id >= 0 ORDER BY id) SETTINGS force_optimize_projection = 1, optimize_read_in_order = 0;
SELECT groupArray(toJSONString(j)) FROM (SELECT j FROM t_stored WHERE id >= 0 ORDER BY id) SETTINGS optimize_use_projections = 0;

-- A projection that stores the column as is, when every part stores the column, is kept.
SELECT '--- allowed';
CREATE TABLE t_allowed
(
    id UInt64,
    t Tuple(a String),
    PROJECTION p_stored (SELECT id, t ORDER BY id)
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_allowed SELECT number, tuple('x') FROM numbers(3);
ALTER TABLE t_allowed MODIFY COLUMN t Tuple(a String, b UInt8) SETTINGS allow_metadata_only_named_tuple_alter = 1;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_allowed';
SELECT groupArray(toJSONString(t)) FROM (SELECT t FROM t_allowed ORDER BY id);

DROP TABLE t_json;
DROP TABLE t_tuple;
DROP TABLE t_allowed;
DROP TABLE t_default;
DROP TABLE t_stored;
