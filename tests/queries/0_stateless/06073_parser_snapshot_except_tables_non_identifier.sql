-- Expected behaviour source: the grammar in the doc comment of
-- src/Parsers/ParserSnapshotQuery.h (there is no page for SNAPSHOT under docs/ yet):
--   SNAPSHOT { TABLE [db.]table_name
--            | ALL [EXCEPT { TABLE table_name | TABLES table_name [, ...]
--                          | DATABASE database_name | DATABASES database_name [, ...] } [, ...]] } [, ...]
--   TO <destination>
-- Every element of an EXCEPT TABLES list is therefore a [db.]table identifier.
-- This test pins what the parser does with a list element that is not an identifier:
-- the EXCEPT TABLES clause fails to parse, and the statement is rejected as a syntax error.
-- The destination is not what is tested here; parseSnapshotDestination accepts any
-- identifier with optional parameters (04119_parser_snapshot_query_ast_format covers it).

SELECT '-- a list of [db.]table identifiers parses, and an unqualified name stays unqualified';
SELECT formatQuery('SNAPSHOT ALL EXCEPT TABLES t1, db2.t2 TO Disk(\'disk1\', \'/snap/\')');

SELECT '-- the first list element is not an identifier';
SELECT formatQuery('SNAPSHOT ALL EXCEPT TABLES 1 TO Disk(\'disk1\', \'/snap/\')'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('SNAPSHOT ALL EXCEPT TABLES \'t1\' TO Disk(\'disk1\', \'/snap/\')'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('SNAPSHOT ALL EXCEPT TABLES (t1) TO Disk(\'disk1\', \'/snap/\')'); -- { serverError SYNTAX_ERROR }

SELECT '-- a later list element is not an identifier';
SELECT formatQuery('SNAPSHOT ALL EXCEPT TABLES t1, 2 TO Disk(\'disk1\', \'/snap/\')'); -- { serverError SYNTAX_ERROR }

SELECT '-- the singular EXCEPT TABLE form is rejected the same way';
SELECT formatQuery('SNAPSHOT ALL EXCEPT TABLE 1 TO Disk(\'disk1\', \'/snap/\')'); -- { serverError SYNTAX_ERROR }
