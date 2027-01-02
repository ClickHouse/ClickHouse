-- One-element tuple rows of an inferred structure are rows, like tuples of more elements (issue #142086).
SELECT * FROM values(tuple(1), tuple(2));
SELECT c1, toTypeName(c1) FROM values(tuple('a'), tuple('b'));
SELECT c1, toTypeName(c1) FROM values(tuple(1), tuple(NULL));
SELECT c1, toTypeName(c1) FROM values(tuple(1), 2.5);
SELECT c1, toTypeName(c1) FROM values(tuple(tuple(1)), tuple(tuple(2)));
SELECT * FROM (VALUES (tuple(1)), (tuple(2))) AS t(x);

-- Unchanged: an explicit structure takes the tuple as the column's value, and tuples of more elements are rows.
SELECT x, toTypeName(x) FROM values('x Tuple(UInt8)', tuple(1), tuple(2));
SELECT * FROM values(tuple(1, 'a'), tuple(2, 'b'));

-- A table defined by `values` evaluates the rows with the server settings, so the tuple can have another size than the inferred structure.
-- A new `CREATE TABLE ... AS values(...)` is not supported: the table is defined by a full `ATTACH`, which needs no `UUID`
-- in a `Memory` database.
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Memory;
SET cast_keep_nullable = 1;
-- A full `ATTACH` logs that it is not recommended.
SET send_logs_level = 'fatal';
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_values_one_element_tuple (c1 UInt8) AS values(tupleElement((tuple(), tuple(1)), 1 + isNullable(CAST(toNullable(1) AS UInt8)))); -- { serverError BAD_ARGUMENTS }
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_values_one_element_tuple (c1 UInt8) AS values(tupleElement((tuple(5, 6), tuple(1)), 1 + isNullable(CAST(toNullable(1) AS UInt8)))); -- { serverError BAD_ARGUMENTS }
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
