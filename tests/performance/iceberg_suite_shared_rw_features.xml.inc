<fragment>
    <create_query>CREATE DATABASE IF NOT EXISTS {database}</create_query>

    <!-- add_column: read across an ADD COLUMN boundary, pre-add data files resolve l_note as NULL; expect countIf(l_note IS NULL) ~ 100000 of 200000. -->
    <create_query>DROP TABLE IF EXISTS {database}.evo_add</create_query>
    <create_query>CREATE TABLE {database}.evo_add (l_orderkey Int32, l_quantity Float64) ENGINE = {engine_function_add_column} SETTINGS compatibility = '26.11'</create_query>
    <create_query>INSERT INTO {database}.evo_add SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 100000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>ALTER TABLE {database}.evo_add ADD COLUMN l_note Nullable(String)</create_query>
    <create_query>INSERT INTO {database}.evo_add SELECT l_orderkey, l_quantity, l_comment FROM tpch10.lineitem LIMIT 100000, 100000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <query>SELECT count(), countIf(l_note IS NULL) FROM {database}.evo_add</query>

    <!-- drop_column: read after a metadata-only DROP COLUMN; the dropped field is skipped when decoding pre-drop data files. -->
    <create_query>DROP TABLE IF EXISTS {database}.evo_drop</create_query>
    <create_query>CREATE TABLE {database}.evo_drop (l_orderkey Int32, l_quantity Float64, l_comment String) ENGINE = {engine_function_drop_column} SETTINGS compatibility = '26.11'</create_query>
    <create_query>INSERT INTO {database}.evo_drop SELECT l_orderkey, l_quantity, l_comment FROM tpch10.lineitem LIMIT 100000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>ALTER TABLE {database}.evo_drop DROP COLUMN l_comment</create_query>
    <query>SELECT count(), sum(l_quantity) FROM {database}.evo_drop</query>

    <!-- rename_column: read the renamed column under its new name qty; field-id-stable resolution over files written as l_quantity. -->
    <create_query>DROP TABLE IF EXISTS {database}.evo_rename</create_query>
    <create_query>CREATE TABLE {database}.evo_rename (l_orderkey Int32, l_quantity Float64) ENGINE = {engine_function_rename_column} SETTINGS compatibility = '26.11'</create_query>
    <create_query>INSERT INTO {database}.evo_rename SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 100000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>ALTER TABLE {database}.evo_rename RENAME COLUMN l_quantity TO qty</create_query>
    <query>SELECT count(), sum(qty) FROM {database}.evo_rename</query>

    <!-- partition_identity_prune: equality on the identity-partitioned l_returnflag keeps one partition and prunes the rest. -->
    <create_query>DROP TABLE IF EXISTS {database}.part_identity</create_query>
    <create_query>CREATE TABLE {database}.part_identity (l_orderkey Int32, l_returnflag String, l_extendedprice Float64) ENGINE = {engine_function_partition_identity} PARTITION BY (l_returnflag) SETTINGS compatibility = '26.11'</create_query>
    <create_query>INSERT INTO {database}.part_identity SELECT l_orderkey, l_returnflag, l_extendedprice FROM tpch10.lineitem LIMIT 200000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <query>SELECT count(), sum(l_extendedprice) FROM {database}.part_identity WHERE l_returnflag = 'R'</query>

    <!-- partition_bucket_prune: equality on l_orderkey lets icebergBucket(16, l_orderkey) prune to a single bucket of 16. -->
    <create_query>DROP TABLE IF EXISTS {database}.part_bucket</create_query>
    <create_query>CREATE TABLE {database}.part_bucket (l_orderkey Int32, l_quantity Float64) ENGINE = {engine_function_partition_bucket} PARTITION BY (icebergBucket(16, l_orderkey)) SETTINGS compatibility = '26.11'</create_query>
    <create_query>INSERT INTO {database}.part_bucket SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 200000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <query>SELECT count(), sum(l_quantity) FROM {database}.part_bucket WHERE l_orderkey = 12345678</query>

    <!-- update_partition_key_move: the prewarm run moves 1-in-5 rows to partition 'X', a cross-partition row move no other mutation scenario triggers; later runs match nothing and commit nothing, because every committed rewrite adds data and position-delete files that the next run would read. -->
    <create_query>DROP TABLE IF EXISTS {database}.upd_part</create_query>
    <create_query>CREATE TABLE {database}.upd_part (l_orderkey Int32, l_returnflag String, l_quantity Float64) ENGINE = {engine_function_update_partition_key_move} PARTITION BY (l_returnflag) SETTINGS compatibility = '26.11'</create_query>
    <create_query>INSERT INTO {database}.upd_part SELECT l_orderkey, l_returnflag, l_quantity FROM tpch10.lineitem LIMIT 200000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <query>ALTER TABLE {database}.upd_part UPDATE l_returnflag = 'X' WHERE l_orderkey % 5 = 0 AND l_returnflag != 'X'</query>

    <!-- sort_order_minmax_read: ORDER BY write into 50K-row files yields tight per-file min/max; the one-month range read prunes on stats produced by ClickHouse's own write. -->
    <create_query>DROP TABLE IF EXISTS {database}.sorted_li</create_query>
    <create_query>CREATE TABLE {database}.sorted_li (l_orderkey Int32, l_shipdate Date, l_extendedprice Float64) ENGINE = {engine_function_sort_order_minmax_read} ORDER BY (l_shipdate, l_orderkey) SETTINGS compatibility = '26.11'</create_query>
    <create_query>INSERT INTO {database}.sorted_li SELECT l_orderkey, l_shipdate, l_extendedprice FROM tpch10.lineitem LIMIT 500000 SETTINGS max_threads = 1, max_insert_threads = 1, iceberg_insert_max_rows_in_data_file = 50000</create_query>
    <query>SELECT count(), sum(l_extendedprice) FROM {database}.sorted_li WHERE l_shipdate BETWEEN toDate('1994-06-01') AND toDate('1994-06-30')</query>

    <!-- nested_types_write_read: round-trips Array/Map/Tuple through Iceberg Parquet; reads back length(tags), props['k'] and rec.1. -->
    <create_query>DROP TABLE IF EXISTS {database}.nested_t</create_query>
    <create_query>CREATE TABLE {database}.nested_t (id Int64, tags Array(String), props Map(String, Int64), rec Tuple(a Int64, b String)) ENGINE = {engine_function_nested_types_write_read} SETTINGS compatibility = '26.11'</create_query>
    <create_query>INSERT INTO {database}.nested_t SELECT number, [toString(number), 'x'], map('k', number), (number, toString(number)) FROM numbers(200000) SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <query>SELECT count(), sum(length(tags)), sum(props['k']), sum(rec.1) FROM {database}.nested_t</query>

    <!-- many_small_data_files: full scan over ~200 tiny data files (iceberg_insert_max_rows_in_data_file = 1000); per-file open and scan-planning overhead. -->
    <create_query>DROP TABLE IF EXISTS {database}.small_files</create_query>
    <create_query>CREATE TABLE {database}.small_files (l_orderkey Int32, l_quantity Float64) ENGINE = {engine_function_many_small_data_files} SETTINGS compatibility = '26.11'</create_query>
    <create_query>INSERT INTO {database}.small_files SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 200000 SETTINGS max_threads = 1, max_insert_threads = 1, iceberg_insert_max_rows_in_data_file = 1000</create_query>
    <query>SELECT count(), sum(l_quantity) FROM {database}.small_files</query>

    <!-- update_every_file: min/max stats cannot refute the modulo predicate, so every run scans the original data; the prewarm run rewrites the matches, later runs match nothing and commit nothing, keeping the file set fixed; 30K rows keeps a single run under the report's 2 s budget. -->
    <create_query>DROP TABLE IF EXISTS {database}.upd_files</create_query>
    <create_query>CREATE TABLE {database}.upd_files (l_orderkey Int32, l_partkey Int32, l_quantity Float64) ENGINE = {engine_function_update_every_file} SETTINGS compatibility = '26.11'</create_query>
    <create_query>INSERT INTO {database}.upd_files SELECT l_orderkey, l_partkey, l_quantity FROM tpch10.lineitem LIMIT 30000 SETTINGS max_threads = 1, max_insert_threads = 1, iceberg_insert_max_rows_in_data_file = 10000</create_query>
    <query>ALTER TABLE {database}.upd_files UPDATE l_quantity = l_quantity + 100 WHERE l_partkey % 10 = 0 AND l_quantity &lt; 100</query>

    <!-- modify_column: metadata-only schema commit; the prewarm run does the real Int32 -> Int64 promotion, later runs re-commit the same type. -->
    <create_query>DROP TABLE IF EXISTS {database}.evo_promote</create_query>
    <create_query>CREATE TABLE {database}.evo_promote (l_orderkey Int32, l_suppkey Int32, l_quantity Float64) ENGINE = {engine_function_modify_column} SETTINGS compatibility = '26.11'</create_query>
    <create_query>INSERT INTO {database}.evo_promote SELECT l_orderkey, l_suppkey, l_quantity FROM tpch10.lineitem LIMIT 100000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <query>ALTER TABLE {database}.evo_promote MODIFY COLUMN l_suppkey Int64</query>

    <!-- read_after_type_promotion: the promotion happens at setup, so every run reads still-Int32 data files under the Int64 schema. -->
    <create_query>DROP TABLE IF EXISTS {database}.evo_promoted</create_query>
    <create_query>CREATE TABLE {database}.evo_promoted (l_orderkey Int32, l_suppkey Int32, l_quantity Float64) ENGINE = {engine_function_read_after_type_promotion} SETTINGS compatibility = '26.11'</create_query>
    <create_query>INSERT INTO {database}.evo_promoted SELECT l_orderkey, l_suppkey, l_quantity FROM tpch10.lineitem LIMIT 100000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>ALTER TABLE {database}.evo_promoted MODIFY COLUMN l_suppkey Int64</create_query>
    <query>SELECT count(), sum(l_suppkey) FROM {database}.evo_promoted</query>

    <!-- delete_position_deletes: the prewarm run writes the real position deletes, later runs scan under merge-on-read, match nothing and commit nothing; 50K rows keeps a single run under the report's 2 s budget. -->
    <create_query>DROP TABLE IF EXISTS {database}.del_pos</create_query>
    <create_query>CREATE TABLE {database}.del_pos (l_orderkey Int32, l_quantity Float64) ENGINE = {engine_function_delete_position_deletes} SETTINGS compatibility = '26.11'</create_query>
    <create_query>INSERT INTO {database}.del_pos SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 50000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <query>ALTER TABLE {database}.del_pos DELETE WHERE l_orderkey % 7 = 0</query>

    <!-- mor_read_position_deletes_roaring: position deletes are written at setup, so every run is a full roaring-bitmap merge-on-read scan over fixed state. -->
    <create_query>DROP TABLE IF EXISTS {database}.del_read</create_query>
    <create_query>CREATE TABLE {database}.del_read (l_orderkey Int32, l_quantity Float64) ENGINE = {engine_function_mor_read_position_deletes} SETTINGS compatibility = '26.11'</create_query>
    <create_query>INSERT INTO {database}.del_read SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 100000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>ALTER TABLE {database}.del_read DELETE WHERE l_orderkey % 7 = 0</create_query>
    <query>SELECT count(), sum(l_quantity) FROM {database}.del_read SETTINGS use_roaring_bitmap_iceberg_positional_deletes = 1</query>

    <!-- mor_read_position_deletes_streaming: the same fixed delete state scanned through IcebergStreamingPositionDeleteTransform (the default path), which merges sorted delete-file positions against each data file instead of materializing a bitmap; pairs with the roaring query above to isolate the two MoR implementations. -->
    <query>SELECT count(), sum(l_quantity) FROM {database}.del_read SETTINGS use_roaring_bitmap_iceberg_positional_deletes = 0</query>

    <!-- optimize_manifests: ten setup commits produce ten manifests; the prewarm run consolidates them, later runs measure the early-returning threshold check. -->
    <create_query>DROP TABLE IF EXISTS {database}.many_manifests</create_query>
    <create_query>CREATE TABLE {database}.many_manifests (l_orderkey Int32, l_quantity Float64) ENGINE = {engine_function_optimize_manifests} SETTINGS compatibility = '26.11'</create_query>
    <create_query>INSERT INTO {database}.many_manifests SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 0, 10000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.many_manifests SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 10000, 10000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.many_manifests SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 20000, 10000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.many_manifests SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 30000, 10000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.many_manifests SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 40000, 10000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.many_manifests SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 50000, 10000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.many_manifests SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 60000, 10000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.many_manifests SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 70000, 10000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.many_manifests SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 80000, 10000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.many_manifests SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 90000, 10000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <query>
        OPTIMIZE TABLE {database}.many_manifests MANIFEST
        SETTINGS allow_experimental_iceberg_compaction = 1, iceberg_manifest_min_count_to_compact = 8
    </query>

    <!-- deep_history_scan: cache-off full scan over a fixed twenty-commit history built at setup, measuring manifest read planning. -->
    <create_query>DROP TABLE IF EXISTS {database}.deep_history</create_query>
    <create_query>CREATE TABLE {database}.deep_history (l_orderkey Int32, l_quantity Float64) ENGINE = {engine_function_deep_history_scan} SETTINGS compatibility = '26.11'</create_query>
    <create_query>INSERT INTO {database}.deep_history SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 0, 5000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.deep_history SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 5000, 5000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.deep_history SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 10000, 5000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.deep_history SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 15000, 5000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.deep_history SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 20000, 5000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.deep_history SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 25000, 5000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.deep_history SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 30000, 5000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.deep_history SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 35000, 5000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.deep_history SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 40000, 5000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.deep_history SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 45000, 5000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.deep_history SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 50000, 5000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.deep_history SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 55000, 5000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.deep_history SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 60000, 5000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.deep_history SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 65000, 5000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.deep_history SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 70000, 5000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.deep_history SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 75000, 5000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.deep_history SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 80000, 5000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.deep_history SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 85000, 5000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.deep_history SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 90000, 5000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <create_query>INSERT INTO {database}.deep_history SELECT l_orderkey, l_quantity FROM tpch10.lineitem LIMIT 95000, 5000 SETTINGS max_threads = 1, max_insert_threads = 1</create_query>
    <query>SELECT count(), sum(l_quantity) FROM {database}.deep_history SETTINGS use_iceberg_metadata_files_cache = 0</query>

    <!-- manifest_grid: twelve single-partition commits of five data files each - many manifests, many entries per manifest. -->
    <create_query>DROP TABLE IF EXISTS {database}.manifest_grid</create_query>
    <create_query>CREATE TABLE {database}.manifest_grid (l_orderkey Int32, l_quantity Float64, l_month Int32) ENGINE = {engine_function_manifest_grid} PARTITION BY (l_month) SETTINGS compatibility = '26.11'</create_query>
    <create_query>INSERT INTO {database}.manifest_grid SELECT l_orderkey, l_quantity, 199401 AS l_month FROM tpch10.lineitem LIMIT 0, 50000 SETTINGS max_threads = 1, max_insert_threads = 1, iceberg_insert_max_rows_in_data_file = 10000</create_query>
    <create_query>INSERT INTO {database}.manifest_grid SELECT l_orderkey, l_quantity, 199402 AS l_month FROM tpch10.lineitem LIMIT 50000, 50000 SETTINGS max_threads = 1, max_insert_threads = 1, iceberg_insert_max_rows_in_data_file = 10000</create_query>
    <create_query>INSERT INTO {database}.manifest_grid SELECT l_orderkey, l_quantity, 199403 AS l_month FROM tpch10.lineitem LIMIT 100000, 50000 SETTINGS max_threads = 1, max_insert_threads = 1, iceberg_insert_max_rows_in_data_file = 10000</create_query>
    <create_query>INSERT INTO {database}.manifest_grid SELECT l_orderkey, l_quantity, 199404 AS l_month FROM tpch10.lineitem LIMIT 150000, 50000 SETTINGS max_threads = 1, max_insert_threads = 1, iceberg_insert_max_rows_in_data_file = 10000</create_query>
    <create_query>INSERT INTO {database}.manifest_grid SELECT l_orderkey, l_quantity, 199405 AS l_month FROM tpch10.lineitem LIMIT 200000, 50000 SETTINGS max_threads = 1, max_insert_threads = 1, iceberg_insert_max_rows_in_data_file = 10000</create_query>
    <create_query>INSERT INTO {database}.manifest_grid SELECT l_orderkey, l_quantity, 199406 AS l_month FROM tpch10.lineitem LIMIT 250000, 50000 SETTINGS max_threads = 1, max_insert_threads = 1, iceberg_insert_max_rows_in_data_file = 10000</create_query>
    <create_query>INSERT INTO {database}.manifest_grid SELECT l_orderkey, l_quantity, 199407 AS l_month FROM tpch10.lineitem LIMIT 300000, 50000 SETTINGS max_threads = 1, max_insert_threads = 1, iceberg_insert_max_rows_in_data_file = 10000</create_query>
    <create_query>INSERT INTO {database}.manifest_grid SELECT l_orderkey, l_quantity, 199408 AS l_month FROM tpch10.lineitem LIMIT 350000, 50000 SETTINGS max_threads = 1, max_insert_threads = 1, iceberg_insert_max_rows_in_data_file = 10000</create_query>
    <create_query>INSERT INTO {database}.manifest_grid SELECT l_orderkey, l_quantity, 199409 AS l_month FROM tpch10.lineitem LIMIT 400000, 50000 SETTINGS max_threads = 1, max_insert_threads = 1, iceberg_insert_max_rows_in_data_file = 10000</create_query>
    <create_query>INSERT INTO {database}.manifest_grid SELECT l_orderkey, l_quantity, 199410 AS l_month FROM tpch10.lineitem LIMIT 450000, 50000 SETTINGS max_threads = 1, max_insert_threads = 1, iceberg_insert_max_rows_in_data_file = 10000</create_query>
    <create_query>INSERT INTO {database}.manifest_grid SELECT l_orderkey, l_quantity, 199411 AS l_month FROM tpch10.lineitem LIMIT 500000, 50000 SETTINGS max_threads = 1, max_insert_threads = 1, iceberg_insert_max_rows_in_data_file = 10000</create_query>
    <create_query>INSERT INTO {database}.manifest_grid SELECT l_orderkey, l_quantity, 199412 AS l_month FROM tpch10.lineitem LIMIT 550000, 50000 SETTINGS max_threads = 1, max_insert_threads = 1, iceberg_insert_max_rows_in_data_file = 10000</create_query>

    <!-- manifest_list_prune: partition-only filter with cache off; all twelve manifests are decoded today, and whole-manifest skipping via the manifest-list partition summary will show here once implemented. -->
    <query>SELECT count(), sum(l_quantity) FROM {database}.manifest_grid WHERE l_month = 199406 SETTINGS use_iceberg_metadata_files_cache = 0</query>

    <!-- manifest_scan: cache-off full scan reading and parsing the twelve manifests. -->
    <query>SELECT count(), sum(l_quantity) FROM {database}.manifest_grid SETTINGS use_iceberg_metadata_files_cache = 0</query>

    <drop_query>DROP TABLE IF EXISTS {database}.evo_add</drop_query>
    <drop_query>DROP TABLE IF EXISTS {database}.evo_drop</drop_query>
    <drop_query>DROP TABLE IF EXISTS {database}.evo_rename</drop_query>
    <drop_query>DROP TABLE IF EXISTS {database}.part_identity</drop_query>
    <drop_query>DROP TABLE IF EXISTS {database}.part_bucket</drop_query>
    <drop_query>DROP TABLE IF EXISTS {database}.upd_part</drop_query>
    <drop_query>DROP TABLE IF EXISTS {database}.sorted_li</drop_query>
    <drop_query>DROP TABLE IF EXISTS {database}.nested_t</drop_query>
    <drop_query>DROP TABLE IF EXISTS {database}.small_files</drop_query>
    <drop_query>DROP TABLE IF EXISTS {database}.upd_files</drop_query>
    <drop_query>DROP TABLE IF EXISTS {database}.evo_promote</drop_query>
    <drop_query>DROP TABLE IF EXISTS {database}.evo_promoted</drop_query>
    <drop_query>DROP TABLE IF EXISTS {database}.del_pos</drop_query>
    <drop_query>DROP TABLE IF EXISTS {database}.del_read</drop_query>
    <drop_query>DROP TABLE IF EXISTS {database}.many_manifests</drop_query>
    <drop_query>DROP TABLE IF EXISTS {database}.deep_history</drop_query>
    <drop_query>DROP TABLE IF EXISTS {database}.manifest_grid</drop_query>
</fragment>
