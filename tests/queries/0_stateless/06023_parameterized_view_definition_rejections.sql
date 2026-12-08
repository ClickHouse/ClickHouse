-- The definition of a parameterized view is analyzed when the view is created, and a query parameter is not
-- a constant there. So a parameter cannot be used where a constant or a name is required.

CREATE VIEW pv AS SELECT number FROM numbers(10) LIMIT {n:UInt64}; -- { serverError INVALID_LIMIT_EXPRESSION }
CREATE VIEW pv AS SELECT number FROM numbers({n:UInt64}); -- { serverError UNKNOWN_FUNCTION }
CREATE VIEW pv AS SELECT {c:Identifier} FROM numbers(10); -- { serverError BAD_QUERY_PARAMETER }

-- The same with a parameter in an expression is accepted.
CREATE VIEW pv AS SELECT number FROM numbers(10) WHERE number < {n:UInt64};
SELECT * FROM pv(n = 2) ORDER BY number;
