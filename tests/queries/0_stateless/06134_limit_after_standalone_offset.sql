-- `DISTINCT ON` leaves a second `LIMIT` after a standalone `OFFSET`. A range without a count there is rejected when the
-- query is parsed, because there is no syntax for an offset without a length next to a range. A parameterized view is
-- not analyzed when it is created, so before the parser check it was stored as text that does not parse.
SELECT formatQuerySingleLine('SELECT DISTINCT ON (a) a FROM t ORDER BY a OFFSET 1 LIMIT AFTER a > 0'); -- { serverError NOT_IMPLEMENTED }
SELECT DISTINCT ON (number) number FROM numbers(3) OFFSET 1 LIMIT AFTER number > 0; -- { clientError NOT_IMPLEMENTED }
SELECT DISTINCT ON (number) number FROM numbers(3) ORDER BY number OFFSET 1 ROWS LIMIT UNTIL number > 1; -- { clientError NOT_IMPLEMENTED }
SELECT DISTINCT ON (number) number FROM numbers(3) ORDER BY number OFFSET 1 ROW LIMIT AFTER number > 0 ALL UNTIL number > 1; -- { clientError NOT_IMPLEMENTED }
CREATE VIEW v_param AS SELECT DISTINCT ON (number) number FROM numbers(10) WHERE number >= {p:UInt64} OFFSET 1 LIMIT AFTER number > 0; -- { clientError NOT_IMPLEMENTED }

-- With a count before the range the offset has its place, and the query formats back.
SELECT formatQuerySingleLine('SELECT DISTINCT ON (a) a FROM t OFFSET 1 LIMIT 2 AFTER a > 0');
