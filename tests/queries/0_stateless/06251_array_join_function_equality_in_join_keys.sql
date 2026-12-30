-- an arrayJoin equality copied into the join keys expanded the array twice

DROP TABLE IF EXISTS t_l;
DROP TABLE IF EXISTS t_r;
CREATE TABLE t_l (k UInt32, a Array(UInt32), f Array(Float64)) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_r (k UInt32, v UInt32) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_l VALUES (1, [1, 2, 2], [1, 2, 2]), (2, [4, 5], [4, 5]), (3, [6], [6]);
INSERT INTO t_r VALUES (1, 2), (2, 5), (3, 7);

SET legacy_array_join_function_nondeterministic_evaluation = 1;

SELECT l.k, r.v, arrayJoin(l.a) AS e FROM t_l AS l INNER JOIN t_r AS r ON l.k = r.k WHERE e = r.v ORDER BY ALL;
SELECT count() FROM t_l AS l, t_r AS r WHERE l.k = r.k AND arrayJoin(l.a) = r.v;
SELECT count() FROM t_l AS l, t_r AS r WHERE l.k = r.k AND arrayJoin(l.f) = r.v;

DROP TABLE t_l;
DROP TABLE t_r;
