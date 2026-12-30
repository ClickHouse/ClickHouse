-- https://github.com/ClickHouse/ClickHouse/issues/130295
-- A text index on map keys or JSON paths must not skip rows without the key or path when `assumeNotNull` reads the value under their NULL.

SET enable_full_text_index = 1;
SET use_skip_indexes = 1;
SET use_query_condition_cache = 0;
SET optimize_functions_to_subcolumns = 1;
-- Otherwise the value under a NULL depends on the other rows of the block.
SET short_circuit_function_evaluation_for_nulls = 0;

CREATE TABLE tab_map (id UInt64, m Map(String, Nullable(UInt64)), INDEX idx mapKeys(m) TYPE text(tokenizer = 'array'))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1, map_serialization_version = 'basic';

-- With buckets, `m['k']` is read as the subcolumn `m.key_k`.
CREATE TABLE tab_map_buckets (id UInt64, m Map(String, Nullable(UInt64)), INDEX idx mapKeys(m) TYPE text(tokenizer = 'array'))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1, map_serialization_version = 'with_buckets';

CREATE TABLE tab_json (id UInt64, j JSON, INDEX idx JSONAllPaths(j) TYPE text(tokenizer = 'array'))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

CREATE TABLE tab_enum (id UInt64, m Map(String, Nullable(Enum8('a' = 1, 'b' = 2))), INDEX idx mapKeys(m) TYPE text(tokenizer = 'array'))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1, map_serialization_version = 'with_buckets';

CREATE TABLE tab_lc (id UInt64, m Map(String, LowCardinality(Nullable(String))), INDEX idx mapKeys(m) TYPE text(tokenizer = 'array'))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1, map_serialization_version = 'with_buckets';

INSERT INTO tab_map VALUES (1, {'k': 5}), (2, {'other': 1}), (3, {'other': 2});
INSERT INTO tab_map_buckets VALUES (1, {'k': 5}), (2, {'other': 1}), (3, {'other': 2});
INSERT INTO tab_json VALUES (1, '{"a": 5}'), (2, '{"b": 1}'), (3, '{"b": 2}');
INSERT INTO tab_enum VALUES (1, {'k': 'b'}), (2, {'other': 'a'}), (3, {'other': 'b'});
INSERT INTO tab_lc VALUES (1, {'k': 'x'}), (2, {'other': 'y'}), (3, {'other': 'z'});

SELECT 'a function of the missing value';
SELECT arraySort(groupArray(id)) FROM tab_map WHERE assumeNotNull(m['k'] + 1) = 1 SETTINGS use_skip_indexes = 0;
SELECT arraySort(groupArray(id)) FROM tab_map WHERE assumeNotNull(m['k'] + 1) = 1;
SELECT arraySort(groupArray(id)) FROM tab_map_buckets WHERE assumeNotNull(m['k'] + 1) = 1;
SELECT arraySort(groupArray(id)) FROM tab_json WHERE assumeNotNull(j.a.:Int64 + 1) = 1 SETTINGS use_skip_indexes = 0;
SELECT arraySort(groupArray(id)) FROM tab_json WHERE assumeNotNull(j.a.:Int64 + 1) = 1;

SELECT 'in a lambda';
SELECT arraySort(groupArray(id)) FROM tab_map WHERE arrayExists(x -> assumeNotNull(m['k'] + x) = 1, [1]);
SELECT arraySort(groupArray(id)) FROM tab_json WHERE arrayExists(x -> assumeNotNull(j.a.:Int64 + x) = 1, [1]);

SELECT 'the missing value of an Enum is 0, not the first member';
SELECT arraySort(groupArray(id)) FROM tab_enum WHERE CAST(assumeNotNull(m['k']), 'Int8') = 0 SETTINGS use_skip_indexes = 0;
SELECT arraySort(groupArray(id)) FROM tab_enum WHERE CAST(assumeNotNull(m['k']), 'Int8') = 0;

SELECT 'the index is still used for the missing value itself';
SELECT arraySort(groupArray(id)) FROM tab_map WHERE assumeNotNull(m['k']) = 5 SETTINGS force_data_skipping_indices = 'idx';
SELECT arraySort(groupArray(id)) FROM tab_map_buckets WHERE assumeNotNull(m['k']) = 5 SETTINGS force_data_skipping_indices = 'idx';
SELECT arraySort(groupArray(id)) FROM tab_json WHERE assumeNotNull(j.a.:Int64) = 5 SETTINGS force_data_skipping_indices = 'idx';
SELECT arraySort(groupArray(id)) FROM tab_enum WHERE assumeNotNull(m['k']) = 'b' SETTINGS force_data_skipping_indices = 'idx', optimize_functions_to_subcolumns = 0;
SELECT arraySort(groupArray(id)) FROM tab_lc WHERE assumeNotNull(m['k']) = 'x' SETTINGS force_data_skipping_indices = 'idx';

DROP TABLE tab_map;
DROP TABLE tab_map_buckets;
DROP TABLE tab_json;
DROP TABLE tab_enum;
DROP TABLE tab_lc;
