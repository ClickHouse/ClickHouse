-- Tags: no-parallel
-- no-parallel: creates and lists global access entities.

-- Review cases for the `[NOT] [I]LIKE` suffix of `SHOW` access entity statements.

DROP ROW POLICY IF EXISTS show_like_rp_a ON default.show_like_rp_t;
DROP ROW POLICY IF EXISTS show_like_rp_b ON default.show_like_rp_t;
DROP ROW POLICY IF EXISTS `NOT` ON default.show_like_rp_t;
DROP USER IF EXISTS show_like_rev_u;
DROP TABLE IF EXISTS default.show_like_rp_t;

CREATE TABLE default.show_like_rp_t (a Int32) ENGINE = Memory;
CREATE ROW POLICY show_like_rp_a ON default.show_like_rp_t USING a > 0 TO ALL;
CREATE ROW POLICY show_like_rp_b ON default.show_like_rp_t USING a > 1 TO ALL;
CREATE ROW POLICY `NOT` ON default.show_like_rp_t USING a > 2 TO ALL;
CREATE USER show_like_rev_u;

SELECT '-- row policies like';
SHOW ROW POLICIES LIKE 'show\_like\_rp\_%';
SELECT '-- policies alias ilike';
SHOW POLICIES ILIKE 'SHOW\_LIKE\_RP\_A%';
SELECT '-- row policies not like matches nothing';
SHOW ROW POLICIES NOT LIKE '%';
SELECT '-- quoted policy name NOT';
SHOW ROW POLICIES `NOT`;
SELECT '-- quoted policy name NOT with pattern';
SHOW ROW POLICIES `NOT` LIKE '%show\_like\_rp\_t';

SELECT '-- ON table exact short name';
SHOW ROW POLICIES ON default.show_like_rp_t LIKE 'show_like_rp_a';
SELECT '-- ON table negated exact short name';
SHOW ROW POLICIES ON default.show_like_rp_t NOT LIKE 'show_like_rp_a';

SELECT '-- masking policies like';
SHOW MASKING POLICIES LIKE 'show\_like\_mp\_%';

SELECT '-- empty pattern matches nothing';
SHOW USERS LIKE '';
SHOW USERS ILIKE '';
SELECT '-- empty pattern is kept by the formatter';
SELECT formatQuery('SHOW USERS LIKE \'\'');
SELECT formatQuery('SHOW ROLES NOT ILIKE \'\'');
SELECT formatQuery('SHOW ROW POLICIES `NOT` LIKE \'x\'');

SELECT '-- quota consumption does not support a pattern';
SHOW QUOTA LIKE '%'; -- { clientError SYNTAX_ERROR }
SHOW CURRENT QUOTA LIKE '%'; -- { clientError SYNTAX_ERROR }
SHOW QUOTAS LIKE 'show\_like\_no\_such\_quota';

DROP ROW POLICY show_like_rp_a ON default.show_like_rp_t;
DROP ROW POLICY show_like_rp_b ON default.show_like_rp_t;
DROP ROW POLICY `NOT` ON default.show_like_rp_t;
DROP USER show_like_rev_u;
DROP TABLE default.show_like_rp_t;
