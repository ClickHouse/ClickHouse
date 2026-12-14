-- Tags: zookeeper

-- An INSERT through an `Alias` with `use_strict_insert_block_limits = 1` must write the blocks the outer insert
-- squashed, with their deduplication info intact: re-squashing them behind the alias sliced that info, so two parts
-- got the same block id (one was dropped as a duplicate), or a merged part hashed rows its info did not describe.

DROP TABLE IF EXISTS alias_rmt;
DROP TABLE IF EXISTS dst_rmt;
DROP TABLE IF EXISTS alias_mt;
DROP TABLE IF EXISTS dst_mt;
DROP TABLE IF EXISTS alias_rmt_merge;
DROP TABLE IF EXISTS dst_rmt_merge;
DROP TABLE IF EXISTS mv_c;
DROP TABLE IF EXISTS alias_c;
DROP TABLE IF EXISTS mv_dst_c;
DROP TABLE IF EXISTS dst_c;

-- A block larger than `max_insert_block_size_bytes` (by its real size) followed by small rows.
CREATE TABLE dst_rmt (k UInt64, s String)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/dst_rmt', 'r1') ORDER BY k
SETTINGS replicated_deduplication_window = 1000;
CREATE TABLE alias_rmt ENGINE = Alias(currentDatabase(), 'dst_rmt');

INSERT INTO alias_rmt SELECT number, if(number < 20, repeat('x', 10000), '') FROM numbers(40) ORDER BY ALL
SETTINGS use_strict_insert_block_limits = 1, max_insert_block_size = 1000000000, max_insert_block_size_bytes = 100000,
    min_insert_block_size_rows = 1000000000, min_insert_block_size_bytes = 1000000000000, insert_squashing_max_memory_ratio = 0,
    max_block_size = 1000, max_threads = 1, max_insert_threads = 1, async_insert = 0, optimize_trivial_insert_select = 0,
    enable_parallel_replicas = 0, parallel_distributed_insert_select = 0, deduplicate_insert = 'enable',
    deduplicate_insert_select = 'enable_even_for_bad_queries', insert_deduplicate = 1;

SELECT 'rmt', count(), sum(length(s)) FROM dst_rmt;

-- The same through a non-replicated deduplicating MergeTree.
CREATE TABLE dst_mt (k UInt64, s String)
ENGINE = MergeTree ORDER BY k
SETTINGS non_replicated_deduplication_window = 1000;
CREATE TABLE alias_mt ENGINE = Alias(currentDatabase(), 'dst_mt');

INSERT INTO alias_mt SELECT number, if(number < 20, repeat('x', 10000), '') FROM numbers(40) ORDER BY ALL
SETTINGS use_strict_insert_block_limits = 1, max_insert_block_size = 1000000000, max_insert_block_size_bytes = 100000,
    min_insert_block_size_rows = 1000000000, min_insert_block_size_bytes = 1000000000000, insert_squashing_max_memory_ratio = 0,
    max_block_size = 1000, max_threads = 1, max_insert_threads = 1, async_insert = 0, optimize_trivial_insert_select = 0,
    enable_parallel_replicas = 0, parallel_distributed_insert_select = 0, deduplicate_insert = 'enable',
    deduplicate_insert_select = 'enable_even_for_bad_queries', insert_deduplicate = 1;

SELECT 'mt', count(), sum(length(s)) FROM dst_mt;

-- Slices of one block merged with the next blocks: their data hash must cover exactly their own rows.
CREATE TABLE dst_rmt_merge (k UInt64, s String)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/dst_rmt_merge', 'r1') ORDER BY k
SETTINGS replicated_deduplication_window = 1000;
CREATE TABLE alias_rmt_merge ENGINE = Alias(currentDatabase(), 'dst_rmt_merge');

INSERT INTO alias_rmt_merge SELECT number, if(number % 20 < 12, repeat('x', 1000), '') FROM numbers(60) ORDER BY ALL
SETTINGS use_strict_insert_block_limits = 1, max_insert_block_size = 1000000000, max_insert_block_size_bytes = 10000,
    min_insert_block_size_rows = 1000000000, min_insert_block_size_bytes = 1000000000000, insert_squashing_max_memory_ratio = 0,
    max_block_size = 1000, max_threads = 1, max_insert_threads = 1, async_insert = 0, optimize_trivial_insert_select = 0,
    enable_parallel_replicas = 0, parallel_distributed_insert_select = 0, deduplicate_insert = 'enable',
    deduplicate_insert_select = 'enable_even_for_bad_queries', insert_deduplicate = 1;

SELECT 'rmt_merge', count(), sum(length(s)) FROM dst_rmt_merge;

-- Strict limits still split the blocks written to the target and to its materialized views.
-- The view triples each block, so only its own strict squashing can split it.
CREATE TABLE dst_c (a UInt64) ENGINE = MergeTree ORDER BY a;
CREATE TABLE mv_dst_c (a UInt64) ENGINE = MergeTree ORDER BY a;
CREATE MATERIALIZED VIEW mv_c TO mv_dst_c AS SELECT arrayJoin([a, a, a]) AS a FROM dst_c;
CREATE TABLE alias_c ENGINE = Alias(currentDatabase(), 'dst_c');
SYSTEM STOP MERGES dst_c;
SYSTEM STOP MERGES mv_dst_c;

INSERT INTO alias_c SELECT number FROM numbers(20)
SETTINGS use_strict_insert_block_limits = 1, max_insert_block_size = 2, min_insert_block_size_rows = 2,
    min_insert_block_size_bytes = 0, max_block_size = 1000, max_threads = 1, max_insert_threads = 1, async_insert = 0;

SELECT 'target', count(), uniqExact(_part) FROM dst_c;
SELECT 'view', count(), uniqExact(_part) FROM mv_dst_c;

DROP TABLE mv_c;
DROP TABLE alias_c;
DROP TABLE mv_dst_c;
DROP TABLE dst_c;
DROP TABLE alias_rmt_merge;
DROP TABLE dst_rmt_merge;
DROP TABLE alias_mt;
DROP TABLE dst_mt;
DROP TABLE alias_rmt;
DROP TABLE dst_rmt;
