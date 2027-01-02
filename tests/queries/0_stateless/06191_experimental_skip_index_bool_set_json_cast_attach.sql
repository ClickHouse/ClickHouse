-- The experimental `cuckoo_filter` and `binary_fuse_filter` skip indexes must not drop matching rows:
--   * a `Bool` subquery set against a `UInt8` key: every nonzero key converts to `true`;
--   * a `CAST` around an absent JSON path: the value is the converted missing value of the subcolumn,
--     not the default of the result type;
-- and a full-definition `ATTACH` must respect the experimental settings like a `CREATE`.

SET allow_experimental_cuckoo_filter_index = 1;
SET allow_experimental_binary_fuse_filter_index = 1;

DROP TABLE IF EXISTS t_bool_cuckoo;
DROP TABLE IF EXISTS t_bool_fuse;
DROP TABLE IF EXISTS t_json_cuckoo;
DROP TABLE IF EXISTS t_json_fuse;
DROP TABLE IF EXISTS t_attach_cuckoo;
DROP TABLE IF EXISTS t_attach_fuse;

CREATE TABLE t_bool_cuckoo (id UInt64, b UInt8, INDEX idx b TYPE cuckoo_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_bool_cuckoo VALUES (1, 1), (2, 2), (3, 3), (4, 0);

CREATE TABLE t_bool_fuse (id UInt64, b UInt8, INDEX idx b TYPE binary_fuse_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_bool_fuse VALUES (1, 1), (2, 2), (3, 3), (4, 0);

SELECT 'bool set';
SELECT groupArray(id) FROM (SELECT id FROM t_bool_cuckoo WHERE b IN (SELECT true) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM t_bool_cuckoo WHERE b IN (SELECT true) ORDER BY id) SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM (SELECT id FROM t_bool_fuse WHERE b IN (SELECT true) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM t_bool_fuse WHERE b IN (SELECT true) ORDER BY id) SETTINGS use_skip_indexes = 0;
-- A set of the key type still uses the index.
SELECT groupArray(id) FROM (SELECT id FROM t_bool_cuckoo WHERE b IN (SELECT toUInt8(2)) ORDER BY id) SETTINGS force_data_skipping_indices = 'idx';
SELECT groupArray(id) FROM (SELECT id FROM t_bool_fuse WHERE b IN (SELECT toUInt8(2)) ORDER BY id) SETTINGS force_data_skipping_indices = 'idx';

CREATE TABLE t_json_cuckoo (id UInt8, j JSON, INDEX idx JSONAllPaths(j) TYPE cuckoo_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_json_cuckoo VALUES (1, '{}'), (2, '{"a" : 5, "x" : [1]}');

CREATE TABLE t_json_fuse (id UInt8, j JSON, INDEX idx JSONAllPaths(j) TYPE binary_fuse_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_json_fuse VALUES (1, '{}'), (2, '{"a" : 5, "x" : [1]}');

SELECT 'json cast';
SELECT count() FROM t_json_cuckoo WHERE CAST(j.x.:`Array(Int64)`, 'String') = '[]';
SELECT count() FROM t_json_cuckoo WHERE CAST(j.x.:`Array(Int64)`, 'String') = '[]' SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_json_cuckoo WHERE CAST(j.x.:`Array(Int64)`, 'String') IN ('[]');
SELECT count() FROM t_json_cuckoo WHERE CAST(j.x.:`Array(Int64)`, 'Nullable(String)') = '[]';
SELECT count() FROM t_json_cuckoo WHERE isNotNull(CAST(j.x.:`Array(Int64)`, 'Nullable(String)'));
SELECT count() FROM t_json_cuckoo WHERE j.a::Date32 = toDate32('1970-01-01');
SELECT count() FROM t_json_cuckoo WHERE j.a::Date32 = toDate32('1970-01-01') SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_json_cuckoo WHERE j.a::Date32 IN (toDate32('1970-01-01'));
SELECT count() FROM t_json_fuse WHERE CAST(j.x.:`Array(Int64)`, 'String') = '[]';
SELECT count() FROM t_json_fuse WHERE CAST(j.x.:`Array(Int64)`, 'String') IN ('[]');
SELECT count() FROM t_json_fuse WHERE CAST(j.x.:`Array(Int64)`, 'Nullable(String)') = '[]';
SELECT count() FROM t_json_fuse WHERE isNotNull(CAST(j.x.:`Array(Int64)`, 'Nullable(String)'));
SELECT count() FROM t_json_fuse WHERE j.a::Date32 = toDate32('1970-01-01');
SELECT count() FROM t_json_fuse WHERE j.a::Date32 IN (toDate32('1970-01-01'));
-- A value other than the missing one still uses the index.
SELECT count() FROM t_json_cuckoo WHERE CAST(j.x.:`Array(Int64)`, 'String') = '[1]' SETTINGS force_data_skipping_indices = 'idx';
SELECT count() FROM t_json_fuse WHERE j.a::Int64 IN (5) SETTINGS force_data_skipping_indices = 'idx';

SELECT 'attach';
SET allow_experimental_cuckoo_filter_index = 0;
SET allow_experimental_binary_fuse_filter_index = 0;
ATTACH TABLE t_attach_cuckoo (k UInt64, INDEX idx k TYPE cuckoo_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY k; -- { serverError SUPPORT_IS_DISABLED }
ATTACH TABLE t_attach_fuse (k UInt64, INDEX idx k TYPE binary_fuse_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY k; -- { serverError SUPPORT_IS_DISABLED }
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE 't_attach_%';

DROP TABLE t_bool_cuckoo;
DROP TABLE t_bool_fuse;
DROP TABLE t_json_cuckoo;
DROP TABLE t_json_fuse;
