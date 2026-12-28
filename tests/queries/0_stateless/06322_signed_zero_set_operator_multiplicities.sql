CREATE TEMPORARY TABLE zeros_left (x Array(Nullable(Float64)));
CREATE TEMPORARY TABLE zeros_right (x Array(Nullable(Float64)));
INSERT INTO zeros_left VALUES ([-0.]), ([-0.]), ([NULL]), ([NULL]);
INSERT INTO zeros_right VALUES ([0.]), ([NULL]);

-- Match the nested zeros without changing the sign of a surviving left row.
SELECT count(), countIf(isNull(x[1])), countIf(1 / x[1] < 0), countIf(1 / x[1] > 0)
FROM (SELECT x FROM zeros_left INTERSECT ALL SELECT x FROM zeros_right);
SELECT count(), countIf(isNull(x[1])), countIf(1 / x[1] < 0), countIf(1 / x[1] > 0)
FROM (SELECT x FROM zeros_left EXCEPT ALL SELECT x FROM zeros_right);
SELECT count(), countIf(isNull(x[1])), countIf(1 / x[1] < 0), countIf(1 / x[1] > 0)
FROM (SELECT x FROM zeros_right INTERSECT ALL SELECT x FROM zeros_left);
SELECT count() FROM (SELECT x FROM zeros_right EXCEPT ALL SELECT x FROM zeros_left);

-- The filter applies to the output, even when the matching key on the right has the other sign.
SELECT count() FROM (SELECT x FROM zeros_left INTERSECT DISTINCT SELECT x FROM zeros_right)
WHERE 1 / x[1] < 0 SETTINGS query_plan_filter_push_down = 1;
SELECT count() FROM (SELECT x FROM zeros_right INTERSECT DISTINCT SELECT x FROM zeros_left)
WHERE 1 / x[1] > 0 SETTINGS query_plan_filter_push_down = 1;
SELECT count() FROM (SELECT x FROM zeros_left EXCEPT DISTINCT SELECT x FROM zeros_right)
WHERE 1 / x[1] < 0 SETTINGS query_plan_filter_push_down = 1;
