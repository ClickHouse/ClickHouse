SET table_alias_hides_original_name = 1;
SET analyzer_compatibility_prefer_alias_over_subcolumn = 1;

DROP TABLE IF EXISTS squality_matcher_lambda_inner;
DROP TABLE IF EXISTS squality_matcher_lambda_outer;
CREATE TABLE squality_matcher_lambda_inner (x UInt64) ENGINE = Memory;
INSERT INTO squality_matcher_lambda_inner VALUES (99);
CREATE TABLE squality_matcher_lambda_outer
(
    x UInt64,
    o ALIAS tuple(arraySum(arrayMap(n -> n + x, [1])))
) ENGINE = Memory;
INSERT INTO squality_matcher_lambda_outer (x) VALUES (1), (2);

SELECT x, (SELECT tuple(o.*) FROM squality_matcher_lambda_inner AS i LIMIT 1)
FROM squality_matcher_lambda_outer AS o ORDER BY x;

SELECT count()
FROM squality_matcher_lambda_outer AS o
WHERE (SELECT tuple(o.*) FROM squality_matcher_lambda_inner AS i LIMIT 1) = tuple(x);

SELECT x, (SELECT tuple(o.COLUMNS('x')) FROM squality_matcher_lambda_inner AS i LIMIT 1)
FROM squality_matcher_lambda_outer AS o ORDER BY x;

DROP TABLE squality_matcher_lambda_inner;
DROP TABLE squality_matcher_lambda_outer;
