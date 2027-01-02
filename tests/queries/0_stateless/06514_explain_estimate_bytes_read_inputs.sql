-- The byte estimates of `EXPLAIN ESTIMATE` count the inputs of the read that the query does not select itself:
-- a stream that a subcolumn shares with another column, the sampling key, the inputs of the mutations applied
-- on the fly, and the columns that lazy materialization would read later.

SET optimize_use_projections = 0, optimize_use_implicit_projections = 0;

DROP TABLE IF EXISTS estimate_nested;
CREATE TABLE estimate_nested (id UInt8, n Nested(a UInt64, b UInt8))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1;
INSERT INTO estimate_nested SELECT number % 2, [], [] FROM numbers(1000);

-- The sizes of `n` are a stream of `n.a` and `n.b` together: 1000 bytes of `id` and 8000 of the sizes.
SELECT 'nested size0', data_uncompressed_bytes FROM (EXPLAIN ESTIMATE SELECT id, n.b.size0 FROM estimate_nested);
SELECT 'nested member', data_uncompressed_bytes FROM (EXPLAIN ESTIMATE SELECT id, n.b FROM estimate_nested);
SELECT 'nested both members', data_uncompressed_bytes FROM (EXPLAIN ESTIMATE SELECT n.a, n.b FROM estimate_nested);

DROP TABLE estimate_nested;

DROP TABLE IF EXISTS estimate_sample;
CREATE TABLE estimate_sample (id UInt64, v UInt8)
ENGINE = MergeTree ORDER BY id SAMPLE BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1;
INSERT INTO estimate_sample SELECT number, number % 2 FROM numbers(1000);

SELECT 'sample', data_uncompressed_bytes FROM (EXPLAIN ESTIMATE SELECT v FROM estimate_sample SAMPLE 1/2);

DROP TABLE estimate_sample;

DROP TABLE IF EXISTS estimate_mutation;
CREATE TABLE estimate_mutation (id UInt8, wide FixedString(128), v UInt8)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1;
INSERT INTO estimate_mutation SELECT number % 2, toFixedString('x', 128), 1 FROM numbers(1000);
SYSTEM STOP MERGES estimate_mutation;
ALTER TABLE estimate_mutation UPDATE v = length(wide) WHERE 1 SETTINGS mutations_sync = 0;

SELECT 'mutation on the fly', data_uncompressed_bytes FROM (EXPLAIN ESTIMATE SELECT v FROM estimate_mutation SETTINGS apply_mutations_on_fly = 1);
SELECT 'mutation not applied', data_uncompressed_bytes FROM (EXPLAIN ESTIMATE SELECT v FROM estimate_mutation SETTINGS apply_mutations_on_fly = 0);

DROP TABLE estimate_mutation;

DROP TABLE IF EXISTS estimate_lazy;
CREATE TABLE estimate_lazy (id UInt64, payload String)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1;
INSERT INTO estimate_lazy SELECT number, repeat('x', 100000) FROM numbers(10);

-- The payload is counted for every selected row, as if it were not read lazily.
SELECT 'lazy materialization', data_uncompressed_bytes >= 1000000 FROM (EXPLAIN ESTIMATE
    SELECT payload FROM estimate_lazy ORDER BY id DESC LIMIT 1 SETTINGS query_plan_optimize_lazy_materialization = 1);

DROP TABLE estimate_lazy;
