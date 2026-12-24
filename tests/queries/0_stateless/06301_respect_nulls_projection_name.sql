-- The nulls action is a part of the generated column name, so the two columns are not ambiguous.
SELECT anyState(x), anyState(x) RESPECT NULLS
FROM VALUES('x Nullable(Int32)', NULL, 42)
FORMAT Null;

SELECT any(x), any(x) RESPECT NULLS, any(x) IGNORE NULLS
FROM VALUES('x Nullable(Int32)', NULL, 42)
FORMAT TSVWithNames;

SELECT first_value(x) RESPECT NULLS OVER (ORDER BY x NULLS FIRST)
FROM VALUES('x Nullable(Int32)', NULL, 42)
FORMAT TSVWithNames;
