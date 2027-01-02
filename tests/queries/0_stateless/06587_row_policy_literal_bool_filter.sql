-- A row policy whose USING condition is a bare literal never reaches the query: the mixer in
-- RowPolicyCache hands the literal to makeASTForLogicalOr, which asks tryGetLiteralBool
-- (src/Parsers/makeASTForLogicalFunction.cpp) for its truth value and folds the filter away.
-- docs/reference/statements/create/row-policy.mdx, "USING clause": a user can only see the rows
-- for which the condition is true, that is, for which it evaluates to a non-zero value.
-- So a non-zero literal must show every row and a zero or NULL literal must show none,
-- whatever numeric kind the literal has.

DROP TABLE IF EXISTS policy_literal;
CREATE TABLE policy_literal (x UInt8) ENGINE = Memory;
INSERT INTO policy_literal VALUES (1), (2), (3);

SELECT 'no policy', count() FROM policy_literal;

-- A negative integer literal is a signed literal (SELECT toTypeName(-1) is Int8), and it is
-- non-zero, so the policy is always true and every row stays visible.
DROP ROW POLICY IF EXISTS pol_negative ON policy_literal;
CREATE ROW POLICY pol_negative ON policy_literal USING -1 TO ALL;
SELECT 'negative int', count() FROM policy_literal;
DROP ROW POLICY pol_negative ON policy_literal;

-- A fractional literal is a Float64 literal, and 1.5 is non-zero: every row stays visible.
DROP ROW POLICY IF EXISTS pol_fraction ON policy_literal;
CREATE ROW POLICY pol_fraction ON policy_literal USING 1.5 TO ALL;
SELECT 'non-zero float', count() FROM policy_literal;
DROP ROW POLICY pol_fraction ON policy_literal;

-- 0.0 is a Float64 literal too, but it is zero, so the policy allows no row.
DROP ROW POLICY IF EXISTS pol_zero_float ON policy_literal;
CREATE ROW POLICY pol_zero_float ON policy_literal USING 0.0 TO ALL;
SELECT 'zero float', count() FROM policy_literal;
DROP ROW POLICY pol_zero_float ON policy_literal;

-- NULL is not a non-zero value either, so the policy allows no row.
DROP ROW POLICY IF EXISTS pol_null ON policy_literal;
CREATE ROW POLICY pol_null ON policy_literal USING NULL TO ALL;
SELECT 'null', count() FROM policy_literal;
DROP ROW POLICY pol_null ON policy_literal;

-- Restrictive and permissive policies are combined with AND, so a non-zero restrictive literal
-- keeps the rows the permissive literal allows and a zero restrictive literal removes them.
DROP ROW POLICY IF EXISTS pol_permissive ON policy_literal;
DROP ROW POLICY IF EXISTS pol_restrictive ON policy_literal;
CREATE ROW POLICY pol_permissive ON policy_literal USING -1 TO ALL;
CREATE ROW POLICY pol_restrictive ON policy_literal USING 1.5 AS RESTRICTIVE TO ALL;
SELECT 'restrictive non-zero', count() FROM policy_literal;
DROP ROW POLICY pol_restrictive ON policy_literal;
CREATE ROW POLICY pol_restrictive ON policy_literal USING 0.0 AS RESTRICTIVE TO ALL;
SELECT 'restrictive zero', count() FROM policy_literal;
DROP ROW POLICY pol_restrictive ON policy_literal;
DROP ROW POLICY pol_permissive ON policy_literal;

SELECT 'policies dropped', count() FROM policy_literal;

DROP TABLE policy_literal;
