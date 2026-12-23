-- A top-level alias in the WHERE condition of a masking policy was formatted after the parentheses,
-- `WHERE (y = 1) AS a`, which does not parse back. It is rejected, as in row policies.
SELECT formatQuery('CREATE MASKING POLICY p ON db.t UPDATE x = 1 WHERE (y = 1 AS a) TO ALL'); -- { serverError SYNTAX_ERROR }
CREATE MASKING POLICY p ON db.t UPDATE x = 1 WHERE (y = 1 AS a) TO ALL; -- { clientError SYNTAX_ERROR }
ALTER MASKING POLICY p ON db.t WHERE (y = 1 AS a); -- { clientError SYNTAX_ERROR }
-- A nested alias stays inside its parentheses and is still accepted.
SELECT formatQuery(formatQuery('CREATE MASKING POLICY p ON db.t UPDATE x = 1 WHERE (y = 1 AS a) AND z = 2 TO ALL'));
