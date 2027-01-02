-- https://github.com/ClickHouse/ClickHouse/issues/147600
-- In a self-join, a column qualified by the table name belongs to the copy without an alias.
-- It does not matter whether the two copies are equal: they can have different modifiers or parameters.

DROP VIEW IF EXISTS self_join_view;
DROP VIEW IF EXISTS self_join_view_ts;
DROP VIEW IF EXISTS self_join_view_param;
DROP VIEW IF EXISTS param_type;
DROP TABLE IF EXISTS self_join;
DROP TABLE IF EXISTS other;

CREATE TABLE self_join (id UInt32, v UInt32, g UInt32, tup Tuple(y UInt32) ALIAS tuple(v)) ENGINE = ReplacingMergeTree ORDER BY id SAMPLE BY id;
INSERT INTO self_join (id, v, g) VALUES (1, 10, 1), (2, 20, 1), (3, 30, 2);
CREATE TABLE other (id UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO other VALUES (1), (2), (3);
CREATE VIEW self_join_view AS SELECT id, v, tup FROM self_join;
CREATE VIEW self_join_view_ts AS SELECT id, v, now64(9) AS ts FROM self_join;
CREATE VIEW self_join_view_param AS SELECT id, v FROM self_join WHERE id >= {min_id:UInt32};
CREATE VIEW param_type AS SELECT id, v, CAST(tuple(v), {type:String}) AS param_type FROM self_join;

SELECT 'no modifier';
SELECT a.id, self_join.id, self_join.v FROM self_join AS a INNER JOIN self_join ON self_join.id = a.id + 1 ORDER BY ALL;
SELECT 'FINAL on the copy without an alias';
SELECT a.id, self_join.id, self_join.v FROM self_join AS a INNER JOIN self_join FINAL ON self_join.id = a.id + 1 ORDER BY ALL;
SELECT 'FINAL on the copy with an alias';
SELECT a.id, self_join.id, self_join.v FROM self_join AS a FINAL INNER JOIN self_join ON self_join.id = a.id + 1 ORDER BY ALL;
SELECT 'FINAL, the copy without an alias on the left';
SELECT a.id, self_join.id, self_join.v FROM self_join FINAL INNER JOIN self_join AS a ON self_join.id = a.id + 1 ORDER BY ALL;
SELECT 'SAMPLE';
SELECT a.id, self_join.id, self_join.v FROM self_join AS a INNER JOIN self_join SAMPLE 1 ON self_join.id = a.id + 1 ORDER BY ALL;
SELECT 'equality of the two copies is a join condition, not a filter on one copy';
SELECT count() FROM self_join AS a INNER JOIN self_join FINAL ON self_join.id = a.id;
SELECT 'LEFT JOIN';
SELECT a.id, self_join.id, self_join.v FROM self_join AS a LEFT JOIN self_join FINAL ON self_join.id = a.id + 1 ORDER BY ALL;
SELECT 'USING';
SELECT a.id, self_join.id, self_join.v FROM self_join AS a INNER JOIN self_join FINAL USING (g) ORDER BY ALL;
SELECT 'comma join';
SELECT a.id, self_join.id, self_join.v FROM self_join AS a, self_join FINAL WHERE self_join.id = a.id + 1 ORDER BY ALL;
SELECT 'database name in the qualifier';
SELECT a.id, {CLICKHOUSE_DATABASE:Identifier}.self_join.v FROM self_join AS a INNER JOIN self_join FINAL ON {CLICKHOUSE_DATABASE:Identifier}.self_join.id = a.id + 1 ORDER BY ALL;
SELECT 'three tables';
SELECT a.id, self_join.id, other.id FROM self_join AS a INNER JOIN self_join FINAL ON self_join.id = a.id + 1 INNER JOIN other ON other.id = self_join.id ORDER BY ALL;
SELECT a.id, self_join.id, other.id FROM self_join AS a, self_join FINAL, other WHERE self_join.id = a.id + 1 AND other.id = self_join.id ORDER BY ALL;
SELECT 'view';
SELECT a.id, self_join_view.id FROM self_join_view AS a INNER JOIN self_join_view FINAL ON self_join_view.id = a.id + 1 ORDER BY ALL SETTINGS analyzer_inline_views = 0;
SELECT a.id, self_join_view.id FROM self_join_view AS a INNER JOIN self_join_view FINAL ON self_join_view.id = a.id + 1 ORDER BY ALL SETTINGS analyzer_inline_views = 1;
SELECT 'view, inlined on both sides';
SELECT a.id, self_join_view.id, self_join_view.tup.y FROM self_join_view AS a INNER JOIN self_join_view ON self_join_view.id = a.id + 1 ORDER BY ALL SETTINGS analyzer_inline_views = 1;
SELECT a.id, self_join_view.id, self_join_view.tup.y FROM self_join_view AS a, self_join_view WHERE self_join_view.id = a.id + 1 ORDER BY ALL SETTINGS analyzer_inline_views = 1;
SELECT a.id, self_join_view_ts.id, self_join_view_ts.v FROM self_join_view_ts AS a INNER JOIN self_join_view_ts ON self_join_view_ts.id = a.id + 1 ORDER BY ALL SETTINGS analyzer_inline_views = 1;
SELECT 'parameterized view';
SELECT a.id, self_join_view_param.id, self_join_view_param.v FROM self_join_view_param(min_id = 1) AS a INNER JOIN self_join_view_param(min_id = 3) ON self_join_view_param.id = a.id + 1 ORDER BY ALL;
SELECT a.id, self_join_view_param.id, self_join_view_param.v FROM self_join_view_param(min_id = 1) AS a, self_join_view_param(min_id = 3) WHERE self_join_view_param.id = a.id + 1 ORDER BY ALL;
SELECT 'CTE';
WITH c AS (SELECT id, tup FROM self_join) SELECT a.id, c.id, c.tup.y FROM c AS a INNER JOIN c ON c.id = a.id + 1 ORDER BY ALL;
WITH c AS (SELECT id, tup FROM self_join) SELECT a.id, c.id, c.tup.y FROM c AS a, c WHERE c.id = a.id + 1 ORDER BY ALL;
WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT a.n, r.n FROM r AS a INNER JOIN r ON r.n = a.n + 1 ORDER BY ALL;
SELECT 'subcolumn of an ALIAS column';
SELECT a.id, self_join.tup.y FROM self_join AS a INNER JOIN self_join ON self_join.id = a.id + 1 ORDER BY ALL;
SELECT a.id, self_join.tup.y FROM self_join AS a INNER JOIN self_join FINAL ON self_join.id = a.id + 1 ORDER BY ALL;
SELECT a.id, self_join.tup.y FROM self_join AS a, self_join WHERE self_join.id = a.id + 1 ORDER BY ALL;

SELECT 'not changed: a name without a qualifier, and two copies that both have an alias';
SELECT v FROM self_join AS a INNER JOIN self_join FINAL ON a.id = 1 AND self_join.id = 2;
SELECT v FROM self_join AS a INNER JOIN self_join FINAL ON a.id = 1 AND self_join.id = 2 SETTINGS single_join_prefer_left_table = 0; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT self_join.id FROM self_join AS a FINAL INNER JOIN self_join AS b ON a.id = b.id INNER JOIN other ON other.id = a.id; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT 'not changed: two copies with different columns, `param_type.id` is a subcolumn on the left and a column on the right';
SELECT param_type.id FROM param_type(type = 'Tuple(id UInt32)') AS a INNER JOIN param_type(type = 'Tuple(y UInt32)') ON a.v = 10 SETTINGS single_join_prefer_left_table = 0; -- { serverError AMBIGUOUS_IDENTIFIER }

DROP VIEW param_type;
DROP VIEW self_join_view_param;
DROP VIEW self_join_view_ts;
DROP VIEW self_join_view;
DROP TABLE other;
DROP TABLE self_join;
