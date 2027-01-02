-- A skip index over `JSONAllPaths(c.j)` or `JSONAllValues(c.j)` knows nothing about a sibling element of `c.j`
-- whose name looks like a path of it, e.g. `j.name`.

SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_json_sibling, t_json_sibling_nullable, t_json_sibling_column, t_json_sibling_typed;

CREATE TABLE t_json_sibling
(
    c Tuple(`j.first` String, j JSON, `j.name` String, `j.path` JSON),
    INDEX idx_bloom JSONAllPaths(c.j) TYPE bloom_filter GRANULARITY 1,
    INDEX idx_token JSONAllPaths(c.j) TYPE tokenbf_v1(256, 2, 0) GRANULARITY 1,
    INDEX idx_ngram JSONAllPaths(c.j) TYPE ngrambf_v1(3, 256, 2, 0) GRANULARITY 1,
    INDEX idx_paths JSONAllPaths(c.j) TYPE text(tokenizer = 'array') GRANULARITY 1,
    INDEX idx_values JSONAllValues(c.j) TYPE text(tokenizer = 'array') GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;

INSERT INTO t_json_sibling VALUES (('hit', '{}', 'hit', '{"leaf":"hit"}')), (('', '{"own":"val"}', '', '{}'));

SELECT 'a sibling element, one index at a time';
SELECT count() FROM t_json_sibling WHERE c.j.name = 'hit' SETTINGS ignore_data_skipping_indices = 'idx_token,idx_ngram,idx_paths,idx_values';
SELECT count() FROM t_json_sibling WHERE c.j.name = 'hit' SETTINGS ignore_data_skipping_indices = 'idx_bloom,idx_ngram,idx_paths,idx_values';
SELECT count() FROM t_json_sibling WHERE c.j.name = 'hit' SETTINGS ignore_data_skipping_indices = 'idx_bloom,idx_token,idx_paths,idx_values';
SELECT count() FROM t_json_sibling WHERE c.j.name = 'hit' SETTINGS ignore_data_skipping_indices = 'idx_bloom,idx_token,idx_ngram,idx_values';
SELECT count() FROM t_json_sibling WHERE c.j.name = 'hit' SETTINGS ignore_data_skipping_indices = 'idx_bloom,idx_token,idx_ngram,idx_paths';

SELECT 'other predicates on sibling elements';
SELECT count() FROM t_json_sibling WHERE c.j.name IN ('hit');
SELECT count() FROM t_json_sibling WHERE c.j.name::String = 'hit';
SELECT count() FROM t_json_sibling WHERE c.j.first = 'hit';
SELECT count() FROM t_json_sibling WHERE c.j.path.leaf = 'hit';
SELECT count() FROM t_json_sibling WHERE isNotNull(c.j.path.leaf);

SELECT 'a path of the indexed JSON uses every index';
SELECT count() FROM t_json_sibling WHERE c.j.own::String = 'val' SETTINGS force_data_skipping_indices = 'idx_bloom,idx_token,idx_ngram,idx_paths,idx_values';
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_json_sibling WHERE c.j.absent = 'val') WHERE explain ILIKE '%Granules: 0/2%';

SELECT 'a Nullable(JSON) element';
CREATE TABLE t_json_sibling_nullable (c Tuple(j Nullable(JSON), `j.name` String), INDEX idx JSONAllPaths(c.j) TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_json_sibling_nullable VALUES (('{"own":"val"}', 'hit'));
SELECT count() FROM t_json_sibling_nullable WHERE c.j.name = 'hit';
SELECT count() FROM t_json_sibling_nullable WHERE c.j.own = 'val' SETTINGS force_data_skipping_indices = 'idx';

SELECT 'a column beside a top-level JSON, one index at a time';
CREATE TABLE t_json_sibling_column
(
    j JSON,
    `j.name` String,
    INDEX idx_token JSONAllPaths(j) TYPE tokenbf_v1(256, 2, 0) GRANULARITY 1,
    INDEX idx_ngram JSONAllPaths(j) TYPE ngrambf_v1(3, 256, 2, 0) GRANULARITY 1,
    INDEX idx_paths JSONAllPaths(j) TYPE text(tokenizer = 'array') GRANULARITY 1,
    INDEX idx_values JSONAllValues(j) TYPE text(tokenizer = 'array') GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_json_sibling_column VALUES ('{}', 'hit');
SELECT count() FROM t_json_sibling_column WHERE j.name = 'hit' SETTINGS ignore_data_skipping_indices = 'idx_ngram,idx_paths,idx_values';
SELECT count() FROM t_json_sibling_column WHERE j.name = 'hit' SETTINGS ignore_data_skipping_indices = 'idx_token,idx_paths,idx_values';
SELECT count() FROM t_json_sibling_column WHERE j.name = 'hit' SETTINGS ignore_data_skipping_indices = 'idx_token,idx_ngram,idx_values';
SELECT count() FROM t_json_sibling_column WHERE j.name = 'hit' SETTINGS ignore_data_skipping_indices = 'idx_token,idx_ngram,idx_paths';

SELECT 'an index over a typed path: the typed path j.a.b is not inside j.a, the path k.a.c is inside k.a';
CREATE TABLE t_json_sibling_typed
(
    j JSON(a JSON, a.b Int64),
    k JSON(a JSON),
    INDEX idx_j_bloom JSONAllPaths(j.a) TYPE bloom_filter GRANULARITY 1,
    INDEX idx_j_paths JSONAllPaths(j.a) TYPE text(tokenizer = 'array') GRANULARITY 1,
    INDEX idx_k_bloom JSONAllPaths(k.a) TYPE bloom_filter GRANULARITY 1,
    INDEX idx_k_paths JSONAllPaths(k.a) TYPE text(tokenizer = 'array') GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_json_sibling_typed VALUES ('{"a.b":42}', '{"a":{"c":1}}');
SELECT count() FROM t_json_sibling_typed WHERE j.a.b = 42 SETTINGS ignore_data_skipping_indices = 'idx_j_paths';
SELECT count() FROM t_json_sibling_typed WHERE j.a.b = 42 SETTINGS ignore_data_skipping_indices = 'idx_j_bloom';
SELECT count() FROM t_json_sibling_typed WHERE k.a.c = 1 SETTINGS force_data_skipping_indices = 'idx_k_bloom,idx_k_paths';

DROP TABLE t_json_sibling, t_json_sibling_nullable, t_json_sibling_column, t_json_sibling_typed;
