-- Tags: no-replicated-database, no-parallel-replicas, no-random-merge-tree-settings
-- no-replicated-database: EXPLAIN output differs for replicated database.
-- no-parallel-replicas: Dictionary is not available on parallel-replica workers.

-- A query with only a numeric comparison of a plain column is simple enough to skip the query tree rewrites,
-- but a plain column of a view can hide `dictGet`, so the inverse dictionary lookup must still look through it.

SET enable_analyzer = 1;
SET explain_query_plan_default = 'legacy';
SET analyzer_inline_views = 0;

DROP VIEW IF EXISTS numeric_view_lookup_v;
DROP DICTIONARY IF EXISTS numeric_view_lookup_dict;
DROP TABLE IF EXISTS numeric_view_lookup_ref;
DROP TABLE IF EXISTS numeric_view_lookup_data;

CREATE TABLE numeric_view_lookup_ref (id UInt64, code UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO numeric_view_lookup_ref VALUES (4242, 7);

CREATE DICTIONARY numeric_view_lookup_dict (id UInt64, code UInt64)
PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'numeric_view_lookup_ref')) LAYOUT(HASHED()) LIFETIME(0);

CREATE TABLE numeric_view_lookup_data (id UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 100, add_minmax_index_for_numeric_columns = 0;
INSERT INTO numeric_view_lookup_data SELECT number FROM numbers(10000);

CREATE VIEW numeric_view_lookup_v AS
SELECT id, dictGetUInt64('numeric_view_lookup_dict', 'code', id) AS code FROM numeric_view_lookup_data;

SELECT 'optimized', count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM numeric_view_lookup_v WHERE code = 7
    SETTINGS optimize_inverse_dictionary_lookup = 1) WHERE explain LIKE '%Granules: 1/100%';
SELECT 'not optimized', count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM numeric_view_lookup_v WHERE code = 7
    SETTINGS optimize_inverse_dictionary_lookup = 0) WHERE explain LIKE '%Granules: 1/100%';

SELECT count() FROM numeric_view_lookup_v WHERE code = 7 SETTINGS optimize_inverse_dictionary_lookup = 1;
SELECT count() FROM numeric_view_lookup_v WHERE code = 7 SETTINGS optimize_inverse_dictionary_lookup = 0;

DROP VIEW numeric_view_lookup_v;
DROP DICTIONARY numeric_view_lookup_dict;
DROP TABLE numeric_view_lookup_ref;
DROP TABLE numeric_view_lookup_data;
