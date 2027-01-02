-- Tags: no-random-settings
-- A sparse payload of a top-N sort, in the sparse fields of a `Tuple` too, is materialized for the rows kept only:
-- by the lookups, the re-merges at the lowered threshold, and the final merge.
SET allow_suspicious_fixed_string_types = 1;

DROP TABLE IF EXISTS repro_sparse_remerge;
DROP TABLE IF EXISTS repro_tuple_sparse;
DROP TABLE IF EXISTS repro_replicated_sparse;

CREATE TABLE repro_sparse_remerge (k UInt64, s String, p FixedString(4096))
ENGINE = MergeTree ORDER BY k
SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5,
    min_bytes_for_wide_part = 0, index_granularity = 8192;

SYSTEM STOP MERGES repro_sparse_remerge;

INSERT INTO repro_sparse_remerge (k, s, p)
SELECT number, repeat('x', 128), if(number % 300 = 0, repeat('y', 4096), '')
FROM numbers(900000)
SETTINGS max_threads = 1, max_block_size = 8192,
    min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;

SELECT sum(k), sum(length(s)), sum(sipHash64(p)), countIf(p != '')
FROM
(
    SELECT k, s, p FROM repro_sparse_remerge
    ORDER BY -toInt64(k), s LIMIT 1000
)
SETTINGS max_threads = 1, max_block_size = 8192,
    max_bytes_before_remerge_sort = '16Mi', max_bytes_before_external_sort = 0,
    max_bytes_ratio_before_external_sort = 0, max_memory_usage = '96Mi', max_untracked_memory = 1,
    optimize_read_in_order = 0, query_plan_optimize_lazy_materialization = 0;

SELECT sum(k), sum(length(s)), sum(sipHash64(p)), countIf(p != '')
FROM
(
    SELECT k, s, p FROM repro_sparse_remerge
    ORDER BY -toInt64(k), s LIMIT 1000
)
SETTINGS max_threads = 1, max_block_size = 8192,
    max_bytes_before_remerge_sort = 0, max_bytes_before_external_sort = 0,
    max_bytes_ratio_before_external_sort = 0, max_memory_usage = '160Mi', max_untracked_memory = 1,
    optimize_read_in_order = 0, query_plan_optimize_lazy_materialization = 0;

CREATE TABLE repro_tuple_sparse (k UInt64, s String, t Tuple(p FixedString(4096), q UInt8))
ENGINE = MergeTree ORDER BY k
SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5,
    min_bytes_for_wide_part = 0, index_granularity = 8192;

SYSTEM STOP MERGES repro_tuple_sparse;

INSERT INTO repro_tuple_sparse (k, s, t)
SELECT number, repeat('x', 128),
    if(number % 300 = 0, tuple(repeat('y', 4096), toUInt8(1)), tuple('', toUInt8(0)))
FROM numbers(900000)
SETTINGS max_threads = 1, max_block_size = 8192,
    min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;

-- The same with the payload in the sparse fields of a `Tuple`.
SELECT sum(k), sum(length(s)), sum(sipHash64(t)), countIf(t.p != '')
FROM
(
    SELECT k, s, t FROM repro_tuple_sparse
    ORDER BY -toInt64(k), s LIMIT 1000
)
SETTINGS max_threads = 1, max_block_size = 8192,
    max_bytes_before_remerge_sort = '16Mi', max_bytes_before_external_sort = 0,
    max_bytes_ratio_before_external_sort = 0, max_memory_usage = '96Mi', max_untracked_memory = 1,
    optimize_read_in_order = 0, query_plan_optimize_lazy_materialization = 0;

CREATE TABLE repro_replicated_sparse (k UInt64, p FixedString(4096))
ENGINE = MergeTree ORDER BY k
SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5, min_bytes_for_wide_part = 0;

SYSTEM STOP MERGES repro_replicated_sparse;

INSERT INTO repro_replicated_sparse (k)
SELECT number FROM numbers(2)
SETTINGS max_block_size = 1;

-- The payload repeated by `ARRAY JOIN` under lazy replication: a `Replicated` column goes on reusing its rows.
SELECT sum(key), sum(sipHash64(p))
FROM
(
    SELECT x * 2 + k AS key, p
    FROM repro_replicated_sparse
    ARRAY JOIN range(50000) AS x
    ORDER BY key LIMIT 90000
)
SETTINGS max_threads = 1, max_block_size = 8192,
    enable_lazy_columns_replication = 1, query_plan_lift_up_array_join = 0,
    query_plan_optimize_lazy_materialization = 0, optimize_read_in_order = 0,
    max_bytes_before_remerge_sort = 0, max_bytes_before_external_sort = 0,
    max_bytes_ratio_before_external_sort = 0,
    max_memory_usage = '16Mi', max_untracked_memory = 1;

CREATE TABLE repro_interleaved_sparse (id UInt64, p FixedString(64))
ENGINE = MergeTree ORDER BY id
SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5, min_bytes_for_wide_part = 0, index_granularity = 8192;

SYSTEM STOP MERGES repro_interleaved_sparse;

INSERT INTO repro_interleaved_sparse (id)
SELECT number FROM numbers(1000000)
SETTINGS max_threads = 1, max_block_size = 8192, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;

-- The chunks hold the same keys: the final merge takes one row of a chunk after another, each with a sparse payload.
SELECT sum(k), sum(sipHash64(p))
FROM
(
    SELECT id % 8192 AS k, p FROM repro_interleaved_sparse
    ORDER BY k LIMIT 900000
)
SETTINGS max_threads = 1, max_block_size = 8192,
    max_bytes_before_remerge_sort = 0, max_bytes_before_external_sort = 0,
    max_bytes_ratio_before_external_sort = 0,
    optimize_read_in_order = 0, query_plan_optimize_lazy_materialization = 0;

CREATE TABLE repro_mixed_replicated (id UInt64, p FixedString(4096))
ENGINE = MergeTree ORDER BY id
SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5, min_bytes_for_wide_part = 0, index_granularity = 8192;

SYSTEM STOP MERGES repro_mixed_replicated;

INSERT INTO repro_mixed_replicated
SELECT number, if(number = 0, 'x', '') FROM numbers(32768)
SETTINGS max_threads = 1, max_block_size = 8192;

INSERT INTO repro_mixed_replicated
SELECT number + 100000, 'dense' FROM numbers(8192)
SETTINGS max_threads = 1, max_block_size = 8192;

-- The payload is `Replicated` with a sparse nested column in some chunks and a full one in others: the merge makes it
-- full, converting the sparse chunks, and releases them with the inputs, before the last output goes downstream.
SELECT sum(sipHash64(repeat(concat(p, '!'), 20)))
FROM
(
    SELECT id % 8192 * 2 + x AS k, p
    FROM repro_mixed_replicated ARRAY JOIN [0, 1] AS x
    ORDER BY k LIMIT 1000
)
SETTINGS max_threads = 1, max_block_size = 8192,
    optimize_read_in_order = 0, query_plan_optimize_lazy_materialization = 0,
    enable_lazy_columns_replication = 1, query_plan_lift_up_array_join = 0,
    max_bytes_before_remerge_sort = 0, max_bytes_before_external_sort = 0,
    max_bytes_ratio_before_external_sort = 0,
    max_untracked_memory = 1, max_memory_usage = '72Mi';

DROP TABLE repro_sparse_remerge;
DROP TABLE repro_tuple_sparse;
DROP TABLE repro_replicated_sparse;
DROP TABLE repro_interleaved_sparse;
DROP TABLE repro_mixed_replicated;
