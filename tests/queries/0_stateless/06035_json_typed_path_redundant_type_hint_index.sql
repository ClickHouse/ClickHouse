-- A type hint on a typed `JSON` path of the hinted type reads the same subcolumn as the name without it,
-- so index analysis matches it to the indexes over that subcolumn.

SET enable_parallel_replicas = 0;
SET explain_query_plan_default = 'legacy';
SET use_query_condition_cache = 0;
SET use_skip_indexes = 1;
SET use_skip_indexes_on_data_read = 0;
SET optimize_use_projections = 1;
SET optimize_use_projection_filtering = 1;

DROP TABLE IF EXISTS events;
DROP TABLE IF EXISTS t_keys;
DROP TABLE IF EXISTS t_overlap;
DROP TABLE IF EXISTS t_hinted_text;
DROP TABLE IF EXISTS t_hinted_keys;
DROP TABLE IF EXISTS t_hinted_partition;
DROP TABLE IF EXISTS t_projection;
DROP TABLE IF EXISTS t_hinted_projection;
DROP TABLE IF EXISTS t_shadowed;
DROP TABLE IF EXISTS t_join_left;
DROP TABLE IF EXISTS t_join_right;
DROP TABLE IF EXISTS t_array_join;
DROP TABLE IF EXISTS t_text_search;

CREATE TABLE events
(
    Id String,
    documents JSON(key Array(JSON(id String)), d Dynamic),
    INDEX idx documents.key.id TYPE text(tokenizer = 'array')
)
ENGINE = MergeTree ORDER BY Id
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';

INSERT INTO events SELECT toString(number), concat('{"key":[{"id":"e-', toString(number), '"}],"other":[{"id":"o-', toString(number), '"}],"d":', toString(number), '}') FROM numbers(10);

SELECT 'Text index';
SELECT trim(explain) FROM (EXPLAIN indexes = 1 SELECT Id FROM events WHERE hasAny(documents.key.:`Array(JSON)`.id, ['abc'])) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';
SELECT trim(explain) FROM (EXPLAIN indexes = 1 SELECT Id FROM events WHERE hasAny(documents.key[].id, ['abc'])) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';

SELECT 'Results';
SELECT Id FROM events WHERE hasAny(documents.key.:`Array(JSON)`.id, ['e-3', 'e-7']) ORDER BY Id;
SELECT Id FROM events WHERE hasAny(documents.key.id, ['e-3', 'e-7']) ORDER BY Id;
SELECT count() FROM events WHERE documents.key.:`Array(JSON)`.id = documents.key.id AND documents.d.:`Dynamic` = documents.d;

SELECT 'Hints that select another subcolumn';
-- A hint on a dynamic path or of another type than the typed path selects another subcolumn and is kept.
SELECT documents.d.:`Int64`, documents.d.:`String`, documents.other.:`Array(JSON)`.id, documents.other.id FROM events ORDER BY Id LIMIT 2;

-- Without the hint the name reads another typed path, so the hint is kept.
CREATE TABLE t_overlap (json JSON(a Array(JSON), `a.b` Int64)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_overlap VALUES ('{"a":[{"b":1}], "a.b":42}');
SELECT json.a.:`Array(JSON)`.b, json.a.b FROM t_overlap;

SELECT 'Result column names';
SELECT documents.key.:`Array(JSON)`.id, documents.key.id, documents.d.:`Dynamic` FROM events ORDER BY Id LIMIT 1 FORMAT TSVWithNames;
DESCRIBE (SELECT documents.key.:`Array(JSON)`.id, documents.key[].id, documents.d.:`Dynamic` FROM events) SETTINGS describe_compact_output = 1;

CREATE TABLE t_keys
(
    j JSON(a UInt32, s String),
    INDEX mm j.s TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY j.a
SETTINGS index_granularity = 1, index_granularity_bytes = '10Mi';

INSERT INTO t_keys SELECT concat('{"a":', toString(number), ',"s":"v', toString(number), '"}') FROM numbers(10);

SELECT 'Primary key';
SELECT trim(explain) FROM (EXPLAIN indexes = 1 SELECT j.a FROM t_keys WHERE j.a.:`UInt32` = 3) WHERE explain LIKE '%Condition:%' OR explain LIKE '%Granules:%';

SELECT 'Minmax index';
SELECT trim(explain) FROM (EXPLAIN indexes = 1 SELECT j.a FROM t_keys WHERE j.s.:`String` = 'v3') WHERE explain LIKE '%Name:%' OR explain LIKE '%Condition:%' OR explain LIKE '%Granules:%';
SELECT j.a.:`UInt32`, j.s.:`String` FROM t_keys WHERE j.a.:`UInt32` = 3 AND j.s.:`String` = 'v3';

-- A key or an index defined with the hint reads the subcolumn by the name with the hint: a query with the hint keeps it.
-- A query without the hint does not match such a key or index.
CREATE TABLE t_hinted_text
(
    Id String,
    documents JSON(key Array(JSON(id String))),
    INDEX idx documents.key.:`Array(JSON)`.id TYPE text(tokenizer = 'array')
)
ENGINE = MergeTree ORDER BY Id
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';

INSERT INTO t_hinted_text SELECT toString(number), concat('{"key":[{"id":"e-', toString(number), '"}]}') FROM numbers(10);

SELECT 'Text index defined with the hint';
SELECT trim(explain) FROM (EXPLAIN indexes = 1 SELECT Id FROM t_hinted_text WHERE hasAny(documents.key.:`Array(JSON)`.id, ['abc'])) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';
SELECT trim(explain) FROM (EXPLAIN indexes = 1 SELECT Id FROM t_hinted_text WHERE hasAny(documents.key[].id, ['abc'])) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';
SELECT trim(explain) FROM (EXPLAIN indexes = 1 SELECT Id FROM t_hinted_text WHERE hasAny(documents.key.id, ['abc'])) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';
SELECT Id FROM t_hinted_text WHERE hasAny(documents.key.:`Array(JSON)`.id, ['e-3', 'e-7']) ORDER BY Id;

CREATE TABLE t_hinted_keys
(
    j JSON(a UInt32, s String),
    INDEX mm j.s.:`String` TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY j.a.:`UInt32`
SETTINGS index_granularity = 1, index_granularity_bytes = '10Mi';

INSERT INTO t_hinted_keys SELECT concat('{"a":', toString(number), ',"s":"v', toString(number), '"}') FROM numbers(10);

SELECT 'Primary key defined with the hint';
SELECT trim(explain) FROM (EXPLAIN indexes = 1 SELECT j.a FROM t_hinted_keys WHERE j.a.:`UInt32` = 3) WHERE explain LIKE '%Condition:%' OR explain LIKE '%Granules:%';
SELECT trim(explain) FROM (EXPLAIN indexes = 1 SELECT j.a FROM t_hinted_keys WHERE j.a = 3) WHERE explain LIKE '%Condition:%' OR explain LIKE '%Granules:%';

SELECT 'Minmax index defined with the hint';
SELECT trim(explain) FROM (EXPLAIN indexes = 1 SELECT j.a FROM t_hinted_keys WHERE j.s.:`String` = 'v3') WHERE explain LIKE '%Name:%' OR explain LIKE '%Condition:%' OR explain LIKE '%Granules:%';
SELECT trim(explain) FROM (EXPLAIN indexes = 1 SELECT j.a FROM t_hinted_keys WHERE j.s = 'v3') WHERE explain LIKE '%Name:%' OR explain LIKE '%Condition:%' OR explain LIKE '%Granules:%';
SELECT j.a.:`UInt32`, j.s.:`String` FROM t_hinted_keys WHERE j.a.:`UInt32` = 3 AND j.s.:`String` = 'v3';

CREATE TABLE t_hinted_partition (j JSON(a UInt32))
ENGINE = MergeTree PARTITION BY j.a.:`UInt32` % 2 ORDER BY tuple()
SETTINGS index_granularity = 1, index_granularity_bytes = '10Mi';

INSERT INTO t_hinted_partition SELECT concat('{"a":', toString(number), '}') FROM numbers(10);

SELECT 'Partition key defined with the hint';
SELECT trim(explain) FROM (EXPLAIN indexes = 1 SELECT j.a FROM t_hinted_partition WHERE j.a.:`UInt32` % 2 = 1) WHERE explain LIKE '%Condition:%' OR explain LIKE '%Parts:%';
SELECT trim(explain) FROM (EXPLAIN indexes = 1 SELECT j.a FROM t_hinted_partition WHERE j.a % 2 = 1) WHERE explain LIKE '%Condition:%' OR explain LIKE '%Parts:%';
SELECT j.a.:`UInt32` AS a FROM t_hinted_partition WHERE j.a.:`UInt32` % 2 = 1 ORDER BY a;

-- A projection over the subcolumn is used by a query with the hint, and so is a projection defined with the hint.
CREATE TABLE t_projection (id UInt32, j JSON(a UInt32), PROJECTION p (SELECT j ORDER BY j.a))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 1, index_granularity_bytes = '10Mi';

CREATE TABLE t_hinted_projection (id UInt32, j JSON(a UInt32), PROJECTION p (SELECT j ORDER BY j.a.:`UInt32`))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 1, index_granularity_bytes = '10Mi';

INSERT INTO t_projection SELECT number, concat('{"a":', toString(number), '}') FROM numbers(100);
INSERT INTO t_hinted_projection SELECT number, concat('{"a":', toString(number), '}') FROM numbers(100);

SELECT 'Projections';
SELECT trim(explain) FROM (EXPLAIN indexes = 1 SELECT j FROM t_projection WHERE j.a.:`UInt32` = 3) WHERE explain LIKE '%ReadFromMergeTree%';
SELECT trim(explain) FROM (EXPLAIN indexes = 1 SELECT j FROM t_hinted_projection WHERE j.a.:`UInt32` = 3) WHERE explain LIKE '%ReadFromMergeTree%';
SELECT j FROM t_projection WHERE j.a.:`UInt32` = 3;
SELECT j FROM t_hinted_projection WHERE j.a.:`UInt32` = 3;

-- The name without the hint is a column of its own, which the primary key reads, so the hint is kept.
CREATE TABLE t_shadowed (j JSON(a UInt32), `j.a` UInt32) ENGINE = MergeTree ORDER BY `j.a`
SETTINGS index_granularity = 1, index_granularity_bytes = '10Mi';
INSERT INTO t_shadowed VALUES ('{"a":1}', 99), ('{"a":99}', 1);

SELECT 'Name without the hint is another column';
SELECT j.a.:`UInt32`, j.a FROM t_shadowed WHERE j.a.:`UInt32` = 1;
SELECT j.a.:`UInt32`, j.a FROM t_shadowed WHERE j.a = 1;

-- A text search function takes the tokenizer and the preprocessor of a text index only if it reads the expression of the
-- index by its name, so with the hint it does not use the index, and its result does not change.
CREATE TABLE t_text_search
(
    j JSON(s String),
    INDEX idx j.s TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(j.s))
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_text_search VALUES ('{"s":"Foo"}');

SELECT 'Text search functions';
SELECT count() FROM t_text_search WHERE hasAllTokens(j.s.:`String`, ['Foo']) SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_text_search WHERE hasAllTokens(j.s.:`String`, ['Foo']) SETTINGS use_skip_indexes = 1;
SELECT count() FROM t_text_search WHERE hasAnyTokens(j.s.:`String`, ['Foo']) SETTINGS use_skip_indexes = 1;
SELECT hasAllTokens(j.s.:`String`, ['Foo']), hasAllTokens(j.s, ['Foo']) FROM t_text_search;
-- Only the unhinted path lowercases both the haystack and the array needle.
SELECT hasAllTokens(j.s.:`String`, ['foo']), hasAllTokens(j.s, ['foo']) FROM t_text_search;

-- Only index analysis drops the hint: the query reads and resolves the name as written.
CREATE TABLE t_join_left (j JSON(a UInt32)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_join_right (j JSON(a UInt32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_join_left VALUES ('{"a":1}');
INSERT INTO t_join_right VALUES ('{"a":2}');

CREATE TABLE t_array_join (j JSON(a Array(JSON(b UInt32)))) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_array_join VALUES ('{"a":[{"b":1},{"b":2}]}');

SELECT 'JOIN USING and ARRAY JOIN';
SELECT j.a.:`UInt32` FROM t_join_left RIGHT JOIN t_join_right USING (j.a.:`UInt32`) SETTINGS join_use_nulls = 0;
SELECT j.a.:`UInt32` FROM t_join_left FULL JOIN t_join_right USING (j.a.:`UInt32`) ORDER BY 1 SETTINGS join_use_nulls = 0;
SELECT j.a.:`Array(JSON)`.b FROM t_array_join ARRAY JOIN j.a.:`Array(JSON)` ORDER BY 1;

-- `Distributed` and `Merge` read the tables that match the name to their keys.
SELECT 'Tables read through other storages';
SELECT count() FROM remote('127.0.0.1', currentDatabase(), t_hinted_keys) WHERE j.a.:`UInt32` = 3 SETTINGS force_primary_key = 1;
SELECT count() FROM remote('127.0.0.1', currentDatabase(), t_keys) WHERE j.a.:`UInt32` = 3 SETTINGS force_primary_key = 1;
SELECT count() FROM merge(currentDatabase(), '^t_hinted_keys$') WHERE j.a.:`UInt32` = 3 SETTINGS force_primary_key = 1;

DROP TABLE events;
DROP TABLE t_keys;
DROP TABLE t_overlap;
DROP TABLE t_hinted_text;
DROP TABLE t_hinted_keys;
DROP TABLE t_hinted_partition;
DROP TABLE t_projection;
DROP TABLE t_hinted_projection;
DROP TABLE t_shadowed;
DROP TABLE t_join_left;
DROP TABLE t_join_right;
DROP TABLE t_array_join;
DROP TABLE t_text_search;
