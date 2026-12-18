-- A set of roles or users is printed back by ASTRolesOrUsersSet::formatImpl. The cases below
-- are the ones where one of the two name lists of the set is absent: a plain CURRENT_USER has
-- no list before EXCEPT, and ALL EXCEPT CURRENT_USER has none after it. The printed text has to
-- stay the grammar that the documentation gives, with no leftover comma and no empty EXCEPT.
-- formatQuerySingleLine() parses the statement and prints the AST again, so the result of each
-- query is the canonical form of the set; the input is written in lower case on purpose.

-- A users set that is only CURRENT_USER: no name list, so only CURRENT_USER is printed.
-- Grammar: docs/reference/statements/set-role.mdx, SET DEFAULT ROLE
--   SET DEFAULT ROLE {NONE | role [,...] | ALL | ALL EXCEPT role [,...]} TO {user|CURRENT_USER} [,...]
SELECT formatQuerySingleLine('set default role none to current_user');

-- ALL with an EXCEPT part that is only CURRENT_USER: no name list after EXCEPT, so EXCEPT is
-- still printed and carries CURRENT_USER alone.
-- Grammar: docs/reference/statements/create/quota.mdx, CREATE QUOTA
--   CREATE QUOTA name ... [TO {role [,...] | ALL | ALL EXCEPT role [,...]}]
SELECT formatQuerySingleLine('create quota q to all   except   current_user');

-- Both name lists present: two names before EXCEPT and one after, which keeps the comma inside
-- a list and the single space in front of EXCEPT.
-- Grammar: docs/reference/statements/create/row-policy.mdx, CREATE ROW POLICY
--   CREATE [ROW] POLICY policy_name ON { [db.]table | db.* } ... [TO {role1 [, role2 ...] | ALL | ALL EXCEPT role1 [, role2 ...]}]
SELECT formatQuerySingleLine('create row policy p on t to a,b except c');
