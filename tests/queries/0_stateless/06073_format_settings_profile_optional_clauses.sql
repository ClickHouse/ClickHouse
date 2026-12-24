-- The optional clauses of CREATE and ALTER SETTINGS PROFILE as the server prints them back:
-- IF EXISTS, IF NOT EXISTS, OR REPLACE, IN <access storage>, RENAME TO and TO <roles>.
--
-- formatQuerySingleLine() parses its argument with the server's own ParserQuery and prints the
-- resulting AST again, so every form below goes through ASTCreateSettingsProfileQuery::formatImpl
-- and the asserted value is the canonical statement. No profile, user or role is created, so the
-- result does not depend on what exists on the server. The printed statement is parsed and printed
-- a second time to show that it is the same statement (column `reparses_unchanged`).
--
-- Documented grammar: docs/reference/statements/create/settings-profile.mdx and
-- docs/reference/statements/alter/settings-profile.mdx
--   CREATE SETTINGS PROFILE [IF NOT EXISTS | OR REPLACE] name1 [, name2 [,...]]
--       [ON CLUSTER cluster_name] [IN access_storage_type] [SETTINGS ...]
--       [TO {{role1 | user1 [,...]} | NONE | ALL | ALL EXCEPT {...}}]
--   ALTER SETTINGS PROFILE [IF EXISTS] name1 [RENAME TO new_name |, name2 [,...]] ...
-- `local_directory` is one of the access storage names of docs/reference/statements/move.mdx.
-- The new name of RENAME TO is printed as a string literal, which is what ALTER USER and ALTER ROLE
-- print as well, and which parseIdentifierOrStringLiteral() reads back as the same name.

SELECT n, formatQuerySingleLine(q) AS formatted, formatQuerySingleLine(formatted) = formatted AS reparses_unchanged
FROM values('n UInt8, q String',
            -- IF EXISTS exists only for ALTER, and RENAME TO is accepted next to it
            (1, 'ALTER SETTINGS PROFILE IF EXISTS p1 RENAME TO p2'),
            -- IF NOT EXISTS and OR REPLACE exist only for CREATE and exclude each other
            (2, 'CREATE SETTINGS PROFILE IF NOT EXISTS p1'),
            (3, 'CREATE SETTINGS PROFILE OR REPLACE p1 IN local_directory SETTINGS max_threads = 4'),
            -- none of the three keywords and no access storage: the shortest form with settings
            (4, 'CREATE SETTINGS PROFILE p1 SETTINGS max_threads = 4'))
ORDER BY n;

-- The TO clause. `TO NONE` assigns the profile to nobody. For ALTER that is a change of the
-- assignment, so the clause has to be printed; a profile created by CREATE is assigned to nobody
-- anyway, so for CREATE the clause says nothing and row 3 prints the canonical statement of row 4.
SELECT n, formatQuerySingleLine(q) AS formatted, formatQuerySingleLine(formatted) = formatted AS reparses_unchanged
FROM values('n UInt8, q String',
            (1, 'CREATE SETTINGS PROFILE p1 TO u1'),
            (2, 'ALTER SETTINGS PROFILE p1 TO NONE'),
            (3, 'CREATE SETTINGS PROFILE p1 TO NONE'),
            (4, 'CREATE SETTINGS PROFILE p1'))
ORDER BY n;
