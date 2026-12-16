-- A column matcher in an INSERT column list (docs/reference/statements/insert-into.mdx: "You can
-- also use an expression with column matcher such as `*`", linking to
-- docs/reference/statements/select/index.mdx#asterisk) may carry a qualifier. The qualifier has
-- to name the insertion table: either by its table name alone, or by both of its parts as
-- `database.table`. Every other qualified name is unknown in the query.

DROP TABLE IF EXISTS qual_dst;
CREATE TABLE qual_dst (a UInt8, b UInt8) ENGINE = Memory;

-- `database.table.*` names the insertion table, so the matcher expands to all of its columns in
-- table order: the two values land in `a` and `b`.
INSERT INTO qual_dst ({CLICKHOUSE_DATABASE:Identifier}.qual_dst.*) VALUES (1, 2);
SELECT a, b FROM qual_dst;

-- The same qualifier in front of a COLUMNS matcher selects only `b`; `a` takes its default.
INSERT INTO qual_dst ({CLICKHOUSE_DATABASE:Identifier}.qual_dst.COLUMNS('^b$')) VALUES (7);
SELECT a, b FROM qual_dst ORDER BY b;

-- Right database, wrong table.
INSERT INTO qual_dst ({CLICKHOUSE_DATABASE:Identifier}.other_table.*) VALUES (3, 4); -- { serverError UNKNOWN_IDENTIFIER }

-- Right table, wrong database.
INSERT INTO qual_dst (other_database.qual_dst.*) VALUES (5, 6); -- { serverError UNKNOWN_IDENTIFIER }

-- A one-part qualifier is matched against the table name, so the database name alone is not a
-- qualifier of the insertion table either.
INSERT INTO qual_dst ({CLICKHOUSE_DATABASE:Identifier}.*) VALUES (8, 9); -- { serverError UNKNOWN_IDENTIFIER }

-- None of the three rejected INSERTs added a row.
SELECT count() FROM qual_dst;

DROP TABLE qual_dst;
