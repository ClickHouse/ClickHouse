-- Tags: no-fasttest
-- no-fasttest: Substrait is not built in fast test

SET enable_substrait = 1;
SET engine_file_truncate_on_insert = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_05843.parquet') SELECT number::Int64 AS k, toString(number) AS s FROM numbers(3);

SELECT replaceRegexpAll(explain, 'file:///[^"]*', 'file:///PATH')
FROM (EXPLAIN SUBSTRAIT SELECT k, s FROM file(currentDatabase() || '_05843.parquet', Parquet, 'k Int64, s String'))
FORMAT TSVRaw;
