-- Tags: no-fasttest
-- no-fasttest: h3ToGeo and geoToH3 need a binary with the Uber H3 library
-- Random settings limits: merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability=(None, 0)
-- The layer-split read path that setting injects rebuilds its range filter from the primary-key AST and
-- analyzes it in the query session, which drops rows of a deviating session whatever the key guard does.

-- `h3togeo_lon_lat_result_order` and `geotoh3_argument_order` change the VALUE a key function produces
-- without changing its type. The stored key is built under the server baseline, while a query
-- predicate or ORDER BY over the same text is analyzed in the session. When the session deviates,
-- the index consumers must not match the two by name: pruning would drop the row the filter keeps,
-- and read-in-order would announce an order the parts do not have. See PR #109196.

DROP TABLE IF EXISTS t_h3_pk;
DROP TABLE IF EXISTS t_h3_part;
DROP TABLE IF EXISTS t_h3_minmax;
DROP TABLE IF EXISTS t_h3_set;
DROP TABLE IF EXISTS t_h3_bloom;
DROP TABLE IF EXISTS t_h3_geo;
DROP TABLE IF EXISTS t_h3_lambda;
DROP TABLE IF EXISTS t_h3_pk_part;

-- 608009741498580991: latitude 80.007, longitude 9.99. 610315033787760639: latitude -0.0005, longitude 69.99.
CREATE TABLE t_h3_pk (h UInt64, v UInt32) ENGINE = MergeTree ORDER BY tupleElement(h3ToGeo(h), 1);
INSERT INTO t_h3_pk VALUES (608009741498580991, 1);
INSERT INTO t_h3_pk VALUES (610315033787760639, 2);

CREATE TABLE t_h3_part (h UInt64, v UInt32) ENGINE = MergeTree PARTITION BY toInt32(tupleElement(h3ToGeo(h), 1)) ORDER BY v;
INSERT INTO t_h3_part VALUES (608009741498580991, 1);
INSERT INTO t_h3_part VALUES (610315033787760639, 2);

CREATE TABLE t_h3_minmax (h UInt64, v UInt32, INDEX i_lat tupleElement(h3ToGeo(h), 1) TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY v;
INSERT INTO t_h3_minmax VALUES (608009741498580991, 1);
INSERT INTO t_h3_minmax VALUES (610315033787760639, 2);

-- set and bloom_filter match the index expression by name themselves instead of through a KeyCondition,
-- so they need the index to be refused as a whole rather than the condition disarmed.
CREATE TABLE t_h3_set (h UInt64, v UInt32, INDEX i_lat tupleElement(h3ToGeo(h), 1) TYPE set(100) GRANULARITY 1) ENGINE = MergeTree ORDER BY v;
INSERT INTO t_h3_set VALUES (608009741498580991, 1);
INSERT INTO t_h3_set VALUES (610315033787760639, 2);

CREATE TABLE t_h3_bloom (h UInt64, v UInt32, INDEX i_lat tupleElement(h3ToGeo(h), 1) TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY v;
INSERT INTO t_h3_bloom VALUES (608009741498580991, 1);
INSERT INTO t_h3_bloom VALUES (610315033787760639, 2);

CREATE TABLE t_h3_geo (lat Float64, lon Float64, v UInt32) ENGINE = MergeTree ORDER BY geoToH3(lat, lon, 5);
INSERT INTO t_h3_geo VALUES (80.0, 10.0, 1);
INSERT INTO t_h3_geo VALUES (0.0, 70.0, 2);

-- The carrier is inside a lambda body, which is not a child node of the key expression.
CREATE TABLE t_h3_lambda (h UInt64, v UInt32) ENGINE = MergeTree ORDER BY arrayMap(x -> tupleElement(h3ToGeo(x), 1), [h]);
INSERT INTO t_h3_lambda VALUES (608009741498580991, 1);
INSERT INTO t_h3_lambda VALUES (610315033787760639, 2);

CREATE TABLE t_h3_pk_part (p UInt8, h UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY tupleElement(h3ToGeo(h), 1);
INSERT INTO t_h3_pk_part VALUES (0, 608009741498580991);
INSERT INTO t_h3_pk_part VALUES (1, 610315033787760639);

SELECT '-- baseline session: the key is used and the result is right';
SELECT h FROM t_h3_pk WHERE tupleElement(h3ToGeo(h), 1) > 50;
-- Parallel replicas can leave the plan with no local MergeTree read at all (on the
-- `parallel_replicas_local_plan = 0` draw), and every plan assertion here reads that step.
SELECT countIf(explain LIKE '%Condition: (tupleElement(h3ToGeo(h), 1) in (50., +Inf))%') AS armed,
       countIf(explain LIKE '%Condition: true%') AS disarmed,
       countIf(explain LIKE '%Parts: 1/2%') AS pruned,
       countIf(explain LIKE '%Parts: 2/2%') AS unpruned
FROM (EXPLAIN indexes = 1 SELECT h FROM t_h3_pk WHERE tupleElement(h3ToGeo(h), 1) > 50 SETTINGS enable_parallel_replicas = 0);
SELECT h FROM t_h3_part WHERE tupleElement(h3ToGeo(h), 1) > 50;
SELECT h FROM t_h3_minmax WHERE tupleElement(h3ToGeo(h), 1) > 50;
-- force_data_skipping_indices throws unless the index really pruned, so these also assert that agreeing
-- sessions keep both skip indexes. The query condition cache is off because a granule verdict cached in
-- one session would answer the other one.
SELECT h FROM t_h3_set WHERE tupleElement(h3ToGeo(h), 1) > 50 SETTINGS force_data_skipping_indices = 'i_lat', use_query_condition_cache = 0;
SELECT h FROM t_h3_bloom WHERE tupleElement(h3ToGeo(h), 1) = 80.00712511716989 SETTINGS force_data_skipping_indices = 'i_lat', use_query_condition_cache = 0;
SELECT v FROM t_h3_geo WHERE geoToH3(lat, lon, 5) = geoToH3(80.0, 10.0, 5);
SELECT h FROM t_h3_lambda WHERE arrayMap(x -> tupleElement(h3ToGeo(x), 1), [h]) > [50.] SETTINGS force_primary_key = 1, enable_parallel_replicas = 0;
-- The two counts below only mean anything while in-order reading is enabled: with it off both are 0,
-- whatever the guard does, so the setting is pinned rather than taken from the session. The read is
-- reversed when `force_primary_key_reverse_order` is randomized on, so both read types count.
-- The coordinates are rounded: their last digits depend on the H3 library version and the platform.
SELECT count() FROM (EXPLAIN SELECT tupleElement(h3ToGeo(h), 1) AS k FROM t_h3_pk ORDER BY k SETTINGS optimize_read_in_order = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%Read type: InOrder%' OR explain LIKE '%Read type: InReverseOrder%';
SELECT round(tupleElement(h3ToGeo(h), 1) AS k, 6) FROM t_h3_pk ORDER BY k;
-- The implicit minmax_count projection answers min/max of the first key column and the partition values
-- from what the parts store, so it may serve only a session that agrees with the baseline.
SELECT count() FROM (EXPLAIN SELECT min(tupleElement(h3ToGeo(h), 1)) FROM t_h3_pk SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%_minmax_count_projection%';
SELECT round(min(tupleElement(h3ToGeo(h), 1)), 6), round(max(tupleElement(h3ToGeo(h), 1)), 6) FROM t_h3_pk SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1;
SELECT count() FROM (EXPLAIN SELECT toInt32(tupleElement(h3ToGeo(h), 1)) AS p, count() FROM t_h3_part GROUP BY p SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%_minmax_count_projection%';
SELECT toInt32(tupleElement(h3ToGeo(h), 1)) AS p, count() FROM t_h3_part GROUP BY p ORDER BY p SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1;

SELECT '-- deviating session: element 1 is now the longitude, so the other row matches and the key must not be used';
SET h3togeo_lon_lat_result_order = 1;
SELECT h FROM t_h3_pk WHERE tupleElement(h3ToGeo(h), 1) > 50;
SELECT countIf(explain LIKE '%Condition: (tupleElement(h3ToGeo(h), 1) in (50., +Inf))%') AS armed,
       countIf(explain LIKE '%Condition: true%') AS disarmed,
       countIf(explain LIKE '%Parts: 1/2%') AS pruned,
       countIf(explain LIKE '%Parts: 2/2%') AS unpruned
FROM (EXPLAIN indexes = 1 SELECT h FROM t_h3_pk WHERE tupleElement(h3ToGeo(h), 1) > 50 SETTINGS enable_parallel_replicas = 0);
SELECT h FROM t_h3_pk WHERE tupleElement(h3ToGeo(h), 1) > 50 SETTINGS force_primary_key = 1; -- { serverError INDEX_NOT_USED }
SELECT h FROM t_h3_part WHERE tupleElement(h3ToGeo(h), 1) > 50;
SELECT h FROM t_h3_minmax WHERE tupleElement(h3ToGeo(h), 1) > 50;
SELECT h FROM t_h3_set WHERE tupleElement(h3ToGeo(h), 1) > 50 SETTINGS use_query_condition_cache = 0;
SELECT h FROM t_h3_set WHERE tupleElement(h3ToGeo(h), 1) > 50 SETTINGS force_data_skipping_indices = 'i_lat'; -- { serverError INDEX_NOT_USED }
SELECT h FROM t_h3_bloom WHERE tupleElement(h3ToGeo(h), 1) = 69.99002414925245 SETTINGS use_query_condition_cache = 0;
SELECT h FROM t_h3_bloom WHERE tupleElement(h3ToGeo(h), 1) = 69.99002414925245 SETTINGS force_data_skipping_indices = 'i_lat'; -- { serverError INDEX_NOT_USED }
SELECT h FROM t_h3_lambda WHERE arrayMap(x -> tupleElement(h3ToGeo(x), 1), [h]) > [50.];
SELECT count() FROM (EXPLAIN SELECT tupleElement(h3ToGeo(h), 1) AS k FROM t_h3_pk ORDER BY k SETTINGS optimize_read_in_order = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%Read type: InOrder%' OR explain LIKE '%Read type: InReverseOrder%';
SELECT round(tupleElement(h3ToGeo(h), 1) AS k, 6) FROM t_h3_pk ORDER BY k;
SELECT count() FROM (EXPLAIN SELECT min(tupleElement(h3ToGeo(h), 1)) FROM t_h3_pk SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%_minmax_count_projection%';
SELECT round(min(tupleElement(h3ToGeo(h), 1)), 6), round(max(tupleElement(h3ToGeo(h), 1)), 6) FROM t_h3_pk SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1;
SELECT count() FROM (EXPLAIN SELECT toInt32(tupleElement(h3ToGeo(h), 1)) AS p, count() FROM t_h3_part GROUP BY p SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%_minmax_count_projection%';
SELECT toInt32(tupleElement(h3ToGeo(h), 1)) AS p, count() FROM t_h3_part GROUP BY p ORDER BY p SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1;
-- The projection still serves the columns that do not depend on h3ToGeo.
SELECT count() FROM (EXPLAIN SELECT p, count() FROM t_h3_pk_part GROUP BY p SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%_minmax_count_projection%';
SELECT count() FROM (EXPLAIN SELECT min(v) FROM t_h3_part SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%_minmax_count_projection%';
SET h3togeo_lon_lat_result_order = 0;

SELECT '-- deviating session for geoToH3: the arguments are exchanged, the result type is not';
SET geotoh3_argument_order = 'lon_lat';
SELECT v FROM t_h3_geo WHERE geoToH3(lat, lon, 5) = geoToH3(80.0, 10.0, 5);
SELECT v FROM t_h3_geo WHERE geoToH3(lat, lon, 5) = geoToH3(80.0, 10.0, 5) SETTINGS force_primary_key = 1; -- { serverError INDEX_NOT_USED }
SET geotoh3_argument_order = 'lat_lon';

SELECT '-- a metadata-changing ALTER under the deviating session does not exchange the stored geoToH3 key either';
ALTER TABLE t_h3_geo MODIFY COMMENT 'touch' SETTINGS geotoh3_argument_order = 'lon_lat';
INSERT INTO t_h3_geo VALUES (80.0, 10.0, 3);
SELECT v FROM t_h3_geo WHERE geoToH3(lat, lon, 5) = geoToH3(80.0, 10.0, 5) ORDER BY v;

DROP TABLE t_h3_pk;
DROP TABLE t_h3_part;
DROP TABLE t_h3_minmax;
DROP TABLE t_h3_set;
DROP TABLE t_h3_bloom;
DROP TABLE t_h3_geo;
DROP TABLE t_h3_lambda;
DROP TABLE t_h3_pk_part;
