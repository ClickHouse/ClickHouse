-- A reference to a table has no `UUID` clause: the clause belongs to the definition of a table and to the target of a view.
-- A reference with the clause was parsed, but it is formatted without the clause,
-- so the query did not survive formatting and parsing back (a logical error in the debug build).

SELECT * FROM system.one UUID '00000000-0000-0000-0000-000000000001'; -- { clientError SYNTAX_ERROR }
SELECT * FROM system.one AS a INNER JOIN system.one UUID '00000000-0000-0000-0000-000000000001' AS b USING (dummy); -- { clientError SYNTAX_ERROR }
DESCRIBE TABLE system.one UUID '00000000-0000-0000-0000-000000000001'; -- { clientError SYNTAX_ERROR }

-- `uuid` after the name of a table is an alias now.
SELECT uuid.dummy FROM system.one uuid;
SELECT uuid.dummy FROM system.one AS uuid;
