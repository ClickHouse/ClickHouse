-- Parser forms of SHOW CREATE <access entity> that no test covers: the no-name
-- default for USER, the explicit CURRENT_USER tag, the `ON db.table` form, and
-- the entity types whose name is mandatory.
--
-- formatQuery() parses its argument on the server with the full ParserQuery and
-- prints the resulting AST back, so the branches of
-- ParserShowCreateAccessEntityQuery::parseImpl are exercised and the assertion
-- is the normalized statement. No entity is created, so the result does not
-- depend on which users, roles or policies exist on the server.
--
-- Documented syntax (docs/reference/statements/show.mdx):
--   SHOW CREATE USER [name1 [, name2 ...] | CURRENT_USER]
--   SHOW CREATE ROLE name1 [, name2 ...]
--   SHOW CREATE [ROW] POLICY name ON [database.]table
--   SHOW CREATE [SETTINGS] PROFILE name1 [, name2 ...]
--   SHOW CREATE MASKING POLICY name ON [database.]table
-- The plural keyword in the printed form is deliberate:
-- ASTShowCreateAccessEntityQuery::getKeyword() returns the plural name whenever
-- the query does not name exactly one entity.

-- USER: the name is optional, and leaving it out means the same as the explicit
-- CURRENT_USER tag.
SELECT formatQuery('SHOW CREATE USER');
SELECT formatQuery('SHOW CREATE USER CURRENT_USER');

-- ROLE: the name is mandatory, so the access entity parser rejects the bare
-- form. ROLE is not a reserved word, so ParserShowCreateQuery then reads it as
-- a table name, because SHOW CREATE <identifier> means SHOW CREATE TABLE.
SELECT formatQuery('SHOW CREATE ROLE');

-- ROW POLICY: `ON *.*` means every policy of every table; without a name and
-- without ON there is nothing to show and the statement is rejected.
SELECT formatQuery('SHOW CREATE ROW POLICY ON *.*');
SELECT formatQuery('SHOW CREATE ROW POLICY'); -- { serverError SYNTAX_ERROR }

-- SETTINGS PROFILE: the name is mandatory, and the two keywords cannot be read
-- as a table name either.
SELECT formatQuery('SHOW CREATE SETTINGS PROFILE'); -- { serverError SYNTAX_ERROR }

-- MASKING POLICY: the documented `name ON database.table` form, and the bare
-- form that is rejected for the same reason as ROW POLICY.
SELECT formatQuery('SHOW CREATE MASKING POLICY p ON db.t');
SELECT formatQuery('SHOW CREATE MASKING POLICY'); -- { serverError SYNTAX_ERROR }
