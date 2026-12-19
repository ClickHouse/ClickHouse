-- Parse failures in the optional clauses of CREATE ROW POLICY.
-- Grammar: docs/reference/statements/create/row-policy.mdx
--   CREATE [ROW] POLICY name ON table [[FOR SELECT] USING {condition | NONE}] ...
-- After FOR the parser takes a comma-separated list of command words and accepts
-- only SELECT and ALL (the two words its expected-set advertises); USING and
-- WITH CHECK each need a condition or NONE. A clause that is opened but left
-- incomplete is a syntax error and creates no policy.

DROP TABLE IF EXISTS rp_for_clause;
CREATE TABLE rp_for_clause (x UInt8) ENGINE = Memory;
INSERT INTO rp_for_clause SELECT number FROM numbers(6);

SELECT '-- FOR without an accepted command word';
CREATE ROW POLICY pbad ON rp_for_clause FOR BOGUS USING x < 3; -- { clientError SYNTAX_ERROR }
CREATE ROW POLICY pbad ON rp_for_clause FOR; -- { clientError SYNTAX_ERROR }
CREATE ROW POLICY pbad ON rp_for_clause FOR SELECT, BOGUS USING x < 3; -- { clientError SYNTAX_ERROR }

SELECT '-- USING without a condition';
CREATE ROW POLICY pbad ON rp_for_clause USING; -- { clientError SYNTAX_ERROR }
CREATE ROW POLICY pbad ON rp_for_clause FOR SELECT USING; -- { clientError SYNTAX_ERROR }

SELECT '-- WITH CHECK without a condition';
CREATE ROW POLICY pbad ON rp_for_clause USING x < 3 WITH CHECK; -- { clientError SYNTAX_ERROR }

SELECT '-- no policy was created by the rejected statements';
SELECT count() FROM system.row_policies WHERE database = currentDatabase();

SELECT '-- without a policy every row is visible';
SELECT count() FROM rp_for_clause;

SELECT '-- FOR SELECT USING x < 3';
CREATE ROW POLICY p1 ON rp_for_clause FOR SELECT USING x < 3 TO ALL;
SELECT count() FROM rp_for_clause;
DROP ROW POLICY p1 ON rp_for_clause;

SELECT '-- FOR ALL USING x < 2';
CREATE ROW POLICY p2 ON rp_for_clause FOR ALL USING x < 2 TO ALL;
SELECT count() FROM rp_for_clause;
DROP ROW POLICY p2 ON rp_for_clause;

SELECT '-- no FOR clause, USING x = 5';
CREATE ROW POLICY p3 ON rp_for_clause USING x = 5 TO ALL;
SELECT count() FROM rp_for_clause;
DROP ROW POLICY p3 ON rp_for_clause;

SELECT '-- FOR SELECT, ALL USING x > 4';
CREATE ROW POLICY p4 ON rp_for_clause FOR SELECT, ALL USING x > 4 TO ALL;
SELECT count() FROM rp_for_clause;
SELECT short_name, select_filter FROM system.row_policies WHERE database = currentDatabase();
DROP ROW POLICY p4 ON rp_for_clause;

SELECT '-- after DROP every row is visible again';
SELECT count() FROM rp_for_clause;

DROP TABLE rp_for_clause;
