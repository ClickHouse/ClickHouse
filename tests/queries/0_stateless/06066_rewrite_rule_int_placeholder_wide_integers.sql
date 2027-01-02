-- Tags: no-parallel
-- no-parallel: rewrite rules are global server state

-- An `Int` placeholder captures an integer literal of any width. Rule matching runs after the
-- substitution of query parameters, and a typed query parameter of a wide integer type is
-- substituted as a literal of that width: `{p:UInt512}` gives a `UInt512` literal. The 512-bit
-- types were missing from the integer kinds that `{x:Int}` accepts, so a `REJECT` rule written
-- with `{x:Int}` did not match a query that passed the value through `{p:UInt512}` or `{p:Int512}`.

CREATE RULE rule_06066_reject AS (SELECT 1 WHERE 1 = {x:Int}) REJECT WITH 'rejected by rule_06066_reject';
SET query_rules = 'rule_06066_reject';

SET param_p = 42;
SELECT 1 WHERE 1 = {p:UInt64}; -- { serverError REWRITE_RULE_REJECTION }
SELECT 1 WHERE 1 = {p:Int64}; -- { serverError REWRITE_RULE_REJECTION }
SELECT 1 WHERE 1 = {p:UInt128}; -- { serverError REWRITE_RULE_REJECTION }
SELECT 1 WHERE 1 = {p:Int128}; -- { serverError REWRITE_RULE_REJECTION }
SELECT 1 WHERE 1 = {p:UInt256}; -- { serverError REWRITE_RULE_REJECTION }
SELECT 1 WHERE 1 = {p:Int256}; -- { serverError REWRITE_RULE_REJECTION }
SELECT 1 WHERE 1 = {p:UInt512}; -- { serverError REWRITE_RULE_REJECTION }
SELECT 1 WHERE 1 = {p:Int512}; -- { serverError REWRITE_RULE_REJECTION }

-- A decimal is not an integer literal, whatever its width: the rule does not match and the query runs.
SELECT 1 WHERE 1 = {p:Decimal512(2)};
SELECT 'a decimal is not captured';

SET query_rules = '';
DROP RULE rule_06066_reject;

-- The captured literal keeps its width and its value in the rewritten query.
CREATE RULE rule_06066_rewrite AS (SELECT {x:Int} AS captured_06066) REWRITE TO (SELECT toTypeName({x:Int}), {x:Int});
SET query_rules = 'rule_06066_rewrite';

SET param_max = '13407807929942597099574024998205846127479365820592393377723561443721764030073546976801874298166903427690031858186486050853753882811946569946433649006084095';
SET param_min = '-6703903964971298549787012499102923063739682910296196688861780721860882015036773488400937149083451713845015929093243025426876941405973284973216824503042048';
SELECT {max:UInt512} AS captured_06066;
SELECT {min:Int512} AS captured_06066;

SET query_rules = '';
DROP RULE rule_06066_rewrite;
