-- SHOW GRANTS prints the FOR clause only when the role set says more than the
-- implicit current user. ASTShowGrantsQuery::formatQueryImpl decides that with
-- one condition over five parts of the set, and no test takes the other side of
-- its parts: a set that names a user besides CURRENT_USER, a set that holds ALL
-- together with CURRENT_USER, and the EXCEPT forms.
--
-- formatQuery() parses its argument on the server with the full ParserQuery and
-- prints the resulting AST back, so the assertion is the normalized statement.
-- No user, role or grant is created, so the result does not depend on which
-- users exist on the server.
--
-- Documented syntax (docs/reference/statements/show.mdx, section "SHOW GRANTS"):
--   SHOW GRANTS [FOR user1 [, user2 ...]] [WITH IMPLICIT] [FINAL]
--   "If the user is not specified, the query returns privileges for the current user."
-- The bare form and the explicit CURRENT_USER form therefore mean the same, and
-- both are printed without the FOR clause.

-- The implicit current user: no FOR clause in either spelling.
SELECT formatQuery('SHOW GRANTS');
SELECT formatQuery('SHOW GRANTS FOR CURRENT_USER');

-- A named user, alone and together with the current user: the FOR clause is
-- printed. ASTRolesOrUsersSet::formatImpl prints the names first and the
-- CURRENT_USER tag last, so the printed set does not follow the written order.
SELECT formatQuery('SHOW GRANTS FOR u1');
SELECT formatQuery('SHOW GRANTS FOR CURRENT_USER, u1');

-- ALL: the FOR clause is printed. ALL already contains the current user, so
-- `ALL, CURRENT_USER` is the same set and is printed as ALL alone. That is not
-- a loss: RolesOrUsersSet::init adds the current user only `if (!all)`, so both
-- spellings build the same set of users.
SELECT formatQuery('SHOW GRANTS FOR ALL');
SELECT formatQuery('SHOW GRANTS FOR ALL, CURRENT_USER');

-- EXCEPT: an exception makes the set differ from the implicit current user even
-- when nothing else is named, so FOR is printed in every EXCEPT form.
SELECT formatQuery('SHOW GRANTS FOR ALL EXCEPT u1');
SELECT formatQuery('SHOW GRANTS FOR CURRENT_USER EXCEPT u1');
SELECT formatQuery('SHOW GRANTS FOR CURRENT_USER EXCEPT CURRENT_USER');

-- The empty set keeps its explicit NONE.
SELECT formatQuery('SHOW GRANTS FOR NONE');

-- The modifiers are printed after the role set, and omitting the FOR clause
-- does not change them.
SELECT formatQuery('SHOW GRANTS WITH IMPLICIT FINAL');
SELECT formatQuery('SHOW GRANTS FOR CURRENT_USER WITH IMPLICIT');
