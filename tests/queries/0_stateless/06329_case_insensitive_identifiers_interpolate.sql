-- Tags: shard

-- With `enable_case_insensitive_syntax` an `INTERPOLATE` target is matched with a result column ignoring case,
-- so a mixed-case table gives the results of its lower-case twin.

SET enable_case_insensitive_syntax = 1;

CREATE TABLE t_mixed (Id UInt64, K UInt64, V UInt64) ENGINE = MergeTree ORDER BY Id;
CREATE TABLE t_lower (id UInt64, k UInt64, v UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_mixed VALUES (1, 1, 10), (3, 4, 30);
INSERT INTO t_lower VALUES (1, 1, 10), (3, 4, 30);

SELECT '-- a target from a matcher';
SELECT * FROM t_mixed ORDER BY K WITH FILL INTERPOLATE (V AS V + 1) FORMAT TSVWithNames;
SELECT * FROM t_lower ORDER BY k WITH FILL INTERPOLATE (v AS v + 1) FORMAT TSVWithNames;

SELECT '-- unused columns of a subquery';
SELECT v, k FROM (SELECT * FROM t_mixed ORDER BY K WITH FILL INTERPOLATE (V AS V + 1, Id AS 7)) ORDER BY k;
SELECT v, k FROM (SELECT * FROM t_lower ORDER BY k WITH FILL INTERPOLATE (v AS v + 1, id AS 7)) ORDER BY k;

SELECT '-- a column of ORDER BY is not a target';
SELECT * FROM t_mixed ORDER BY Id WITH FILL INTERPOLATE (Id AS 99); -- { serverError INVALID_WITH_FILL_EXPRESSION }
SELECT * FROM t_mixed ORDER BY 1 WITH FILL INTERPOLATE (Id AS 99); -- { serverError INVALID_WITH_FILL_EXPRESSION }
SELECT * FROM t_mixed ORDER BY Id, K WITH FILL INTERPOLATE (Id AS 99); -- { serverError INVALID_WITH_FILL_EXPRESSION }
SELECT * FROM t_mixed ORDER BY Id, K WITH FILL FROM 1 TO 6 INTERPOLATE (Id AS 99) SETTINGS use_with_fill_by_sorting_prefix = 0; -- { serverError INVALID_WITH_FILL_EXPRESSION }
SELECT * FROM remote('127.0.0.{1,2}', currentDatabase(), 't_mixed') ORDER BY Id WITH FILL INTERPOLATE (Id AS 99); -- { serverError INVALID_WITH_FILL_EXPRESSION }

SELECT '-- result columns whose names differ only in case';
SELECT V, * FROM t_mixed ORDER BY K WITH FILL INTERPOLATE (V AS V + 1) FORMAT TSVWithNames;
SELECT Id + 100 AS v, * FROM (SELECT * FROM t_mixed) ORDER BY K WITH FILL INTERPOLATE (v AS 77) FORMAT TSVWithNames;
SELECT Id + 100 AS v, * REPLACE (Id * 2 AS V) FROM t_mixed ORDER BY K WITH FILL INTERPOLATE (v AS 77) FORMAT TSVWithNames;

SELECT '-- the setting of the subquery is used';
SELECT V, K FROM (SELECT * FROM t_mixed ORDER BY k WITH FILL INTERPOLATE (v AS v + 1) SETTINGS enable_case_insensitive_syntax = 1) ORDER BY K SETTINGS enable_case_insensitive_syntax = 0;

SELECT '-- shards';
SELECT * FROM remote('127.0.0.{1,2}', currentDatabase(), 't_mixed') ORDER BY K WITH FILL INTERPOLATE (V AS V + 1);

DROP TABLE t_mixed;
DROP TABLE t_lower;
