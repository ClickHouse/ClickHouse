-- The parser of RENAME and EXCHANGE: the accepted forms, and the forms it must reject.
-- Expected behaviour: the documented syntax in ParserRenameQuery::getDocumentation
-- (src/Parsers/ParserRenameQuery.cpp), i.e.
--   RENAME [DATABASE|TABLE|DICTIONARY] name TO new_name [,...] [ON CLUSTER cluster]
--   EXCHANGE TABLES|DICTIONARIES name_A AND name_B [ON CLUSTER cluster]
-- formatQuery() lets the server parse a statement without executing it, so every form below
-- is checked by the parser alone: no database, table or dictionary has to exist.

SELECT 'accepted';

-- The names are identifiers, the delimiter is TO, and ON CLUSTER is optional.
SELECT formatQuery('RENAME DATABASE a TO b');
SELECT formatQuery('RENAME DATABASE IF EXISTS a TO b ON CLUSTER c');
SELECT formatQuery('RENAME TABLE a TO b, c TO d');
SELECT formatQuery('RENAME DICTIONARY a TO b');

-- The entity keyword may be left out for tables ("you can use a simpler sql" in the docs).
SELECT formatQuery('RENAME db1.t1 TO db2.t2');

-- EXCHANGE takes exactly two names and uses AND as the delimiter.
SELECT formatQuery('EXCHANGE TABLES a AND b');
SELECT formatQuery('EXCHANGE DICTIONARIES a AND b');
SELECT formatQuery('EXCHANGE TABLES a AND b ON CLUSTER c');

SELECT 'rejected: RENAME DATABASE';

-- A database name is an identifier, not a literal, before and after TO.
SELECT formatQuery('RENAME DATABASE IF EXISTS 1 TO b'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('RENAME DATABASE a TO 1'); -- { serverError SYNTAX_ERROR }

-- The delimiter is mandatory, and the only delimiter is TO.
SELECT formatQuery('RENAME DATABASE a b'); -- { serverError SYNTAX_ERROR }

-- ON must be followed by CLUSTER.
SELECT formatQuery('RENAME DATABASE a TO b ON foo'); -- { serverError SYNTAX_ERROR }

SELECT 'rejected: RENAME TABLE and EXCHANGE';

-- The same three rules hold for tables and dictionaries.
SELECT formatQuery('RENAME TABLE 1 TO b'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('RENAME TABLE a TO 1'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('RENAME TABLE a b'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('RENAME TABLE a TO b ON foo'); -- { serverError SYNTAX_ERROR }

-- Every element of a list of renames must be complete.
SELECT formatQuery('RENAME TABLE a TO b, 1 TO c'); -- { serverError SYNTAX_ERROR }

-- EXCHANGE does not take TO, and RENAME does not take AND.
SELECT formatQuery('EXCHANGE TABLES a TO b'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('RENAME TABLE a AND b'); -- { serverError SYNTAX_ERROR }
