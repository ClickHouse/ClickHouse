-- Tags: no-parallel
-- no-parallel: rewrite rules are global server state

-- A rule written against an exact `Array` or `Tuple` literal must match the same value supplied through
-- a typed query parameter with signed or wide integer elements, like a scalar literal does.

CREATE RULE rule_06501_array AS (SELECT [42]) REWRITE TO (SELECT 'array rewritten');
CREATE RULE rule_06501_tuple AS (SELECT (42, 'x')) REWRITE TO (SELECT 'tuple rewritten');

SET param_a = '[42]';
SET param_t = '(42, \'x\')';

SET query_rules = 'rule_06501_array';
SELECT [42];
SELECT {a:Array(UInt64)};
SELECT {a:Array(Int64)};
SELECT {a:Array(UInt128)};
SELECT {a:Array(Nullable(Int32))};

SET query_rules = 'rule_06501_tuple';
SELECT (42, 'x');
SELECT {t:Tuple(UInt64, String)};
SELECT {t:Tuple(Int64, String)};
SELECT {t:Tuple(Int256, String)};

-- A `Date` parameter is substituted as its day number, but it is not that integer: neither an exact
-- integer template nor an `Int` placeholder matches it.
CREATE RULE rule_06501_date_exact AS (SELECT 19723) REWRITE TO (SELECT 'wrong query');
CREATE RULE rule_06501_date_int AS (SELECT {x:Int}) REWRITE TO (SELECT 'wrong query');

SET param_d = '2024-01-01';
SET param_dt = '2024-01-01 00:00:00';
SET param_e = 'a';
SET param_ad = '[\'2024-01-01\']';

SET query_rules = 'rule_06501_date_exact';
SELECT 19723;
SELECT {d:Date};
SELECT {d:Date32};
SELECT {d:Nullable(Date)};
SELECT {ad:Array(Date)};

SET query_rules = 'rule_06501_date_int';
SELECT 19723;
SELECT {d:Date};
SELECT {dt:DateTime('UTC')};
SELECT {e:Enum8('a' = 1)};

SET query_rules = '';
DROP RULE rule_06501_array;
DROP RULE rule_06501_tuple;
DROP RULE rule_06501_date_exact;
DROP RULE rule_06501_date_int;
