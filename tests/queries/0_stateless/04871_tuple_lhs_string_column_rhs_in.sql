-- A tuple LHS with a bare string column RHS is a one-element set whose value is compared with
-- the text of the tuple, like in `IN (SELECT <string>)`: a value that is not that text, such as
-- a string that is not a tuple at all, is not a member.

SELECT ('a', 'b') IN (rhs) FROM (SELECT materialize('(''a'',''b'')') AS rhs);
SELECT ('a', 'b') NOT IN (rhs) FROM (SELECT materialize('(''x'',''y'')') AS rhs);
SELECT ('a', 'b') IN (rhs) FROM (SELECT materialize('(''x'',''y'')') AS rhs);
SELECT ('a', 'b') IN (rhs) FROM (SELECT materialize(toLowCardinality('(''a'',''b'')')) AS rhs);
SELECT ('a', 'b') IN (rhs) FROM (SELECT materialize('not a tuple') AS rhs);
