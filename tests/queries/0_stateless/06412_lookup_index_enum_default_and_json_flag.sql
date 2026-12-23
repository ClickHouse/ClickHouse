-- An unmatched row of a `LEFT JOIN` served by a `table_join` lookup index must hold the default of the data type,
-- which for an `Enum` without a zero element is its first element, not the invalid zero.

SET enable_analyzer = 1, allow_experimental_lookup_index = 1, max_parallel_replicas = 1;
SET enable_parallel_replicas = 0, max_rows_in_join = 0, max_bytes_in_join = 0, serialize_query_plan = 0, query_plan_join_swap_table = 'false';

DROP TABLE IF EXISTS lookup_enum_dim;
CREATE TABLE lookup_enum_dim
(
    id UInt64,
    e Enum8('x' = 1, 'y' = 2),
    t Tuple(Enum8('a' = 5), String),
    LOOKUP INDEX j (id) TYPE table_join
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO lookup_enum_dim VALUES (1, 'y', ('a', 'v'));

SELECT 'hash', f.id, toInt8(d.e), d.e, toInt8(d.t.1), d.t.2
FROM (SELECT arrayJoin([1, 2])::UInt64 AS id) f LEFT ALL JOIN lookup_enum_dim d ON f.id = d.id
ORDER BY f.id SETTINGS join_algorithm = 'hash', join_use_nulls = 0;

SELECT 'direct', f.id, toInt8(d.e), d.e, toInt8(d.t.1), d.t.2
FROM (SELECT arrayJoin([1, 2])::UInt64 AS id) f LEFT ALL JOIN lookup_enum_dim d ON f.id = d.id
ORDER BY f.id SETTINGS join_algorithm = 'direct,hash', join_use_nulls = 0;

DROP TABLE lookup_enum_dim;

-- The `is_lookup_index` flag of a JSON index declaration must agree with the command or the slot it is in,
-- otherwise the formatted DDL (replayed by `ON CLUSTER` or a `Replicated` database) does not parse.
SELECT formatQueryFromJSON(replaceOne(replaceOne(
    parseQueryToJSON('ALTER TABLE t ADD LOOKUP INDEX idx (id) TYPE table_set'),
    '"is_lookup_index":true', '"is_lookup_index":false'), '"granularity":0', '"granularity":1')); -- { serverError BAD_ARGUMENTS }

SELECT formatQueryFromJSON(replaceOne(
    parseQueryToJSON('ALTER TABLE t ADD INDEX idx id TYPE minmax'),
    '"name":"idx"', '"name":"idx","is_lookup_index":true')); -- { serverError BAD_ARGUMENTS }

SELECT formatQueryFromJSON(replaceOne(replaceOne(
    parseQueryToJSON('CREATE TABLE t (id UInt64, LOOKUP INDEX idx (id) TYPE table_set) ENGINE = MergeTree ORDER BY id'),
    '"is_lookup_index":true', '"is_lookup_index":false'), '"granularity":0', '"granularity":1')); -- { serverError BAD_ARGUMENTS }

SELECT formatQueryFromJSON(replaceOne(
    parseQueryToJSON('CREATE TABLE t (id UInt64, INDEX idx id TYPE minmax) ENGINE = MergeTree ORDER BY id'),
    '"name":"idx"', '"name":"idx","is_lookup_index":true')); -- { serverError BAD_ARGUMENTS }

-- Consistent declarations are accepted.
SELECT formatQueryFromJSON(parseQueryToJSON('ALTER TABLE t ADD LOOKUP INDEX idx (id) TYPE table_set'));
SELECT formatQueryFromJSON(parseQueryToJSON('CREATE TABLE t (id UInt64, LOOKUP INDEX idx (id) TYPE table_set) ENGINE = MergeTree ORDER BY id'));
