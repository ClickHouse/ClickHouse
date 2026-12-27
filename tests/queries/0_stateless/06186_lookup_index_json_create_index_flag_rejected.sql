-- The parser-private `part_of_create_index_query` flag of an index declaration makes the formatter omit the
-- index name. It must not be accepted from the `clickhouse_json` dialect for a `LOOKUP INDEX` in `CREATE TABLE`
-- or for `ALTER TABLE ... ADD [LOOKUP] INDEX`, otherwise the persisted or replayed DDL becomes unparsable.

SELECT formatQueryFromJSON(replaceOne(
    parseQueryToJSON('CREATE TABLE t (id UInt64, LOOKUP INDEX idx (id) TYPE table_set) ENGINE = MergeTree ORDER BY id'),
    '"name":"idx"', '"name":"idx","part_of_create_index_query":true')); -- { serverError BAD_ARGUMENTS }

SELECT formatQueryFromJSON(replaceOne(
    parseQueryToJSON('ALTER TABLE t ADD LOOKUP INDEX idx (id) TYPE table_set'),
    '"name":"idx"', '"name":"idx","part_of_create_index_query":true')); -- { serverError BAD_ARGUMENTS }

SELECT formatQueryFromJSON(replaceOne(
    parseQueryToJSON('ALTER TABLE t ADD INDEX idx id TYPE minmax'),
    '"name":"idx"', '"name":"idx","part_of_create_index_query":true')); -- { serverError BAD_ARGUMENTS }

-- Without the flag the declarations are accepted.
SELECT formatQueryFromJSON(parseQueryToJSON('ALTER TABLE t ADD LOOKUP INDEX idx (id) TYPE table_set'));
