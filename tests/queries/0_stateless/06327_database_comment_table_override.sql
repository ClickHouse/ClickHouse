-- Re-formatting the database definition must parse both clauses in their original order.
WITH 'CREATE DATABASE db COMMENT ''example'' TABLE OVERRIDE t (COLUMNS (x UInt64))' AS q
SELECT formatQuerySingleLine(formatQuery(q)) FORMAT TSVRaw;

WITH 'CREATE DATABASE db ENGINE = Atomic COMMENT ''example'' TABLE OVERRIDE t (COLUMNS (x UInt64)), TABLE OVERRIDE u (COLUMNS (y String))' AS q
SELECT formatQuerySingleLine(formatQuerySingleLine(q)) FORMAT TSVRaw;
