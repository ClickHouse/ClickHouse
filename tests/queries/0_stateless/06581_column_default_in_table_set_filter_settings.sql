-- A default `p IN keys` of a column missing in a part reads `keys` with the `additional_table_filters` of the reading
-- query. The default is evaluated with the settings of the storage, but a filter is analyzed with the settings of the
-- reading query, as when the query reads `keys` directly: a filter that depends on a setting, and the matching of
-- its key with `enable_case_insensitive_syntax`, give the same rows as for the direct `p IN keys`.

-- With parallel replicas a part may be read by a replica, which runs the query with the settings of the cluster.
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS keys;

CREATE TABLE keys (p UInt8) ENGINE = MergeTree ORDER BY p;
INSERT INTO keys VALUES (0), (1);
CREATE TABLE t (p UInt8) ENGINE = MergeTree ORDER BY p;
INSERT INTO t VALUES (0), (1);
ALTER TABLE t ADD COLUMN f UInt8 DEFAULT p IN keys;

SELECT 'setting in the filter';
SELECT p, p IN keys FROM t ORDER BY p
SETTINGS transform_null_in = 1, additional_table_filters = {'keys': 'p = toUInt8(getSetting(''transform_null_in''))'};
SELECT p, f FROM t ORDER BY p
SETTINGS transform_null_in = 1, additional_table_filters = {'keys': 'p = toUInt8(getSetting(''transform_null_in''))'};

SELECT 'case-insensitive key';
SELECT p, p IN keys FROM t ORDER BY p
SETTINGS enable_case_insensitive_syntax = 1, additional_table_filters = {'KEYS': 'p = 1'};
SELECT p, f FROM t ORDER BY p
SETTINGS enable_case_insensitive_syntax = 1, additional_table_filters = {'KEYS': 'p = 1'};

DROP TABLE t;
DROP TABLE keys;
