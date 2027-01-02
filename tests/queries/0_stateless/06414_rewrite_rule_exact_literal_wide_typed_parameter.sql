-- Tags: no-parallel
-- no-parallel: rewrite rules are global server state

-- A rule written against an integer literal must also match the same value supplied through a typed
-- query parameter of any integer type. The literal of `{p:Int64}` or `{p:UInt128}` keeps the `Field`
-- kind of the parameter type, while the parser gives `42` the kind `UInt64`, so the exact literal did
-- not match and the rule was bypassed.

CREATE RULE rule_06414_reject AS (SELECT number FROM numbers(100) WHERE number = 42) REJECT WITH 'literal 42 is rejected';
CREATE RULE rule_06414_rewrite AS (SELECT 42) REWRITE TO (SELECT 999);
CREATE RULE rule_06414_negative AS (SELECT -42) REWRITE TO (SELECT 777);

SET param_p = 42;
SET param_n = -42;

SET query_rules = 'rule_06414_reject';
SELECT number FROM numbers(100) WHERE number = 42; -- { serverError REWRITE_RULE_REJECTION }
SELECT number FROM numbers(100) WHERE number = {p:UInt64}; -- { serverError REWRITE_RULE_REJECTION }
SELECT number FROM numbers(100) WHERE number = {p:Int64}; -- { serverError REWRITE_RULE_REJECTION }
SELECT number FROM numbers(100) WHERE number = {p:Int32}; -- { serverError REWRITE_RULE_REJECTION }
SELECT number FROM numbers(100) WHERE number = {p:UInt128}; -- { serverError REWRITE_RULE_REJECTION }
SELECT number FROM numbers(100) WHERE number = {p:Int256}; -- { serverError REWRITE_RULE_REJECTION }
-- Another value is not rejected.
SELECT number FROM numbers(100) WHERE number = {n:Int64};

SET query_rules = 'rule_06414_rewrite';
SELECT 42;
SELECT {p:UInt64};
SELECT {p:Int64};
SELECT {p:UInt128};
SELECT {n:Int64};

SET query_rules = 'rule_06414_negative';
SELECT -42;
SELECT {n:Int64};
SELECT {n:Int128};
SELECT {p:Int64};

SET query_rules = '';
DROP RULE rule_06414_reject;
DROP RULE rule_06414_rewrite;
DROP RULE rule_06414_negative;
