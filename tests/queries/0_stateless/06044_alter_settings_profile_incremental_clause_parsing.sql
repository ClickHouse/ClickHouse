-- Parsing of the incremental clauses of ALTER SETTINGS PROFILE.
--
-- Grammar: docs/reference/statements/alter/settings-profile.mdx, the same text as the
-- "ALTER SETTINGS PROFILE" entry of ParserCreateSettingsProfileQuery::getDocumentation(). Next to
-- the replacing `SETTINGS`/`INHERIT` form it documents these incremental clauses:
--     [ADD|MODIFY SETTINGS variable [= value] [MIN [=] m] [MAX [=] m]
--                          [CONST|READONLY|WRITABLE|CHANGEABLE_IN_READONLY] [,...]]
--     [SET variable [= value] ... [,...]]   -- documented as an alias for MODIFY SETTINGS
--     [DROP SETTINGS variable [,...]]
--     [ADD PROFILES name [,...]]   [DROP PROFILES name [,...]]
--     [DROP ALL SETTINGS]          [DROP ALL PROFILES]
-- Clauses are combined by writing them one after another, as in the documented examples
-- `DROP SETTINGS a ADD SETTINGS b = 1` and `DROP SETTINGS readonly ADD SETTINGS max_threads = 8
-- MIN 4 MAX 16 WRITABLE`; the `[,...]` of a clause repeats that clause's own item.
--
-- formatQuerySingleLineOrNull parses its argument with the server's own ParserQuery and returns the
-- canonical statement, or NULL when the argument is not a statement. A plain ALTER SETTINGS PROFILE
-- would be parsed by clickhouse-client, so the function is what puts the server's parser on the
-- statement. The test only parses: it creates, alters and reads no access entity.

SELECT '-- documented clauses: accepted, canonical form';

SELECT clauses, formatQuerySingleLineOrNull('ALTER SETTINGS PROFILE p ' || clauses) AS parsed
FROM values('n UInt8, clauses String',
            (1, 'DROP SETTINGS a ADD SETTINGS b = 1'),
            (2, 'DROP SETTINGS readonly ADD SETTINGS max_threads = 8 MIN 4 MAX 16 WRITABLE'),
            (3, 'MODIFY SETTINGS a = 1 DROP SETTINGS b'),
            (4, 'MODIFY SETTINGS a = 1, b = 2'),
            (5, 'SET max_threads = 8'),
            (6, 'ADD PROFILES q'),
            (7, 'DROP PROFILES q'),
            (8, 'DROP ALL SETTINGS DROP ALL PROFILES'))
ORDER BY n;

SELECT '-- not a documented statement: rejected';

SELECT clauses, formatQuerySingleLineOrNull('ALTER SETTINGS PROFILE p ' || clauses) AS parsed
FROM values('n UInt8, clauses String',
            -- the `[,...]` of ADD|MODIFY SETTINGS repeats a setting, so what follows the comma has
            -- to be another setting; the documented way to add a DROP is case 1 or case 3 above
            (1, 'ADD SETTINGS a = 1, DROP SETTINGS b'),
            (2, 'MODIFY SETTINGS a = 1, DROP SETTINGS b'),
            -- a profile name and a setting name are an identifier or a string literal, not a number
            (3, 'ADD PROFILES 42'),
            (4, 'ADD SETTINGS 42'),
            (5, 'DROP SETTINGS 42'),
            -- PROFILES is documented with ADD and DROP only, ALL PROFILES with DROP only
            (6, 'MODIFY PROFILES q'),
            (7, 'MODIFY ALL PROFILES'),
            -- DROP ALL SETTINGS carries no `[,...]`, so there is nothing a comma could repeat
            (8, 'DROP ALL SETTINGS, DROP ALL SETTINGS'))
ORDER BY n;
