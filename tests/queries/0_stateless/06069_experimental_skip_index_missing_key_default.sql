-- A missing map key or an absent JSON path yields the value of `IColumn::insertDefault`, which is not
-- `IDataType::getDefault` for `Date32`. Tuple-valued `IN` sets have several key columns.

SET allow_experimental_cuckoo_filter_index = 1;
SET allow_experimental_binary_fuse_filter_index = 1;
SET optimize_functions_to_subcolumns = 0;

DROP TABLE IF EXISTS t_cuckoo_date32;
DROP TABLE IF EXISTS t_fuse_date32;
DROP TABLE IF EXISTS t_cuckoo_tuple;
DROP TABLE IF EXISTS t_fuse_tuple;
DROP TABLE IF EXISTS t_cuckoo_json;
DROP TABLE IF EXISTS t_fuse_json;

CREATE TABLE t_cuckoo_date32 (id UInt64, m Map(String, Date32), INDEX idx mapKeys(m) TYPE cuckoo_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
CREATE TABLE t_fuse_date32 (id UInt64, m Map(String, Date32), INDEX idx mapKeys(m) TYPE binary_fuse_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_cuckoo_date32 VALUES (1, map('x', '2020-01-01')), (2, map('k', '2020-01-01')), (3, map('k', '1970-01-01'));
INSERT INTO t_fuse_date32 VALUES (1, map('x', '2020-01-01')), (2, map('k', '2020-01-01')), (3, map('k', '1970-01-01'));

SELECT 'date32';
SELECT groupArray(id) FROM (SELECT id FROM t_cuckoo_date32 WHERE m['k'] IN ('1970-01-01') ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM t_cuckoo_date32 WHERE m['k'] = toDate32('1970-01-01') ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM t_fuse_date32 WHERE m['k'] IN ('1970-01-01') ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM t_fuse_date32 WHERE m['k'] = toDate32('1970-01-01') ORDER BY id);

CREATE TABLE t_cuckoo_tuple (id UInt64, m Map(String, Tuple(String, UInt64)), INDEX idx mapKeys(m) TYPE cuckoo_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
CREATE TABLE t_fuse_tuple (id UInt64, m Map(String, Tuple(String, UInt64)), INDEX idx mapKeys(m) TYPE binary_fuse_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_cuckoo_tuple VALUES (1, map('x', ('a', 1))), (2, map('k', ('a', 1)));
INSERT INTO t_fuse_tuple VALUES (1, map('x', ('a', 1))), (2, map('k', ('a', 1)));

SELECT 'tuple map';
SELECT groupArray(id) FROM (SELECT id FROM t_cuckoo_tuple WHERE m['k'] IN (('a', 1)) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM t_fuse_tuple WHERE m['k'] IN (('a', 1)) ORDER BY id);

CREATE TABLE t_cuckoo_json (id UInt64, j JSON(a Tuple(String, UInt64)), INDEX idx JSONAllPaths(j) TYPE cuckoo_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
CREATE TABLE t_fuse_json (id UInt64, j JSON(a Tuple(String, UInt64)), INDEX idx JSONAllPaths(j) TYPE binary_fuse_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_cuckoo_json VALUES (1, '{"b": 1}'), (2, '{"a": ["a", 1]}');
INSERT INTO t_fuse_json VALUES (1, '{"b": 1}'), (2, '{"a": ["a", 1]}');

SELECT 'tuple json';
SELECT groupArray(id) FROM (SELECT id FROM t_cuckoo_json WHERE j.a IN (('a', 1)) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM t_fuse_json WHERE j.a IN (('a', 1)) ORDER BY id);

DROP TABLE t_cuckoo_date32;
DROP TABLE t_fuse_date32;
DROP TABLE t_cuckoo_tuple;
DROP TABLE t_fuse_tuple;
DROP TABLE t_cuckoo_json;
DROP TABLE t_fuse_json;
