-- A JOIN key of the type `Dynamic` or `JSON` cannot be used to prune the probe side by a runtime filter.
-- The cases cover a primary key, skip indexes and column statistics.

SET allow_dynamic_type_in_join_keys = 1;
SET enable_join_runtime_filters = 1;
SET enable_join_runtime_filters_index_analysis = 1;
SET use_skip_indexes_on_data_read = 1;
SET use_statistics_for_part_pruning = 1;
SET materialize_statistics_on_insert = 1;
SET min_marks_per_part_to_load_statistics = 0;
SET join_runtime_filter_min_probe_rows = 0;
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_join_swap_table = 'false';
SET join_algorithm = 'hash';
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS probe, build;

CREATE TABLE probe
(
    key Int64,
    indexed Int64,
    plain Int64,
    json JSON,
    INDEX indexed_minmax indexed TYPE minmax,
    INDEX json_set json TYPE set(0)
)
ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 8, auto_statistics_types = 'basic';

INSERT INTO probe SELECT number, number, number, toJSONString(map('a', number)) FROM numbers(1000);

CREATE TABLE build (d Dynamic, json JSON) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO build SELECT number::Int64, toJSONString(map('a', number)) FROM numbers(10);

SELECT 'primary key', count() FROM probe JOIN build ON probe.key = build.d;
SELECT 'minmax index', count() FROM probe JOIN build ON probe.indexed = build.d;
SELECT 'statistics', count() FROM probe JOIN build ON probe.plain = build.d;
SELECT 'JSON path', count() FROM probe JOIN build ON probe.key = build.json.a;

SET allow_dynamic_type_in_join_keys = 0;
SELECT 'JSON, set index', count() FROM probe JOIN build ON probe.json = build.json;

DROP TABLE probe, build;
