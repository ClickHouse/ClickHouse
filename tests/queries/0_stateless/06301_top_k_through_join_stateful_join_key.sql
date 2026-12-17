-- the join computes its keys above a moved sort, so a stateful key keeps the sort above the join
SET max_threads = 1, join_algorithm = 'hash', query_plan_join_swap_table = 0, query_plan_read_in_order_through_join = 0;
SET query_plan_top_k_through_join = 1;

SELECT a.id, b.number FROM (SELECT number AS id FROM numbers(10)) AS a LEFT JOIN numbers(30) AS b ON b.number = a.id + rowNumberInAllBlocks()
ORDER BY a.id DESC LIMIT 2;
SELECT a.id, b.number FROM (SELECT DISTINCT number AS id FROM numbers(10)) AS a LEFT JOIN numbers(30) AS b ON b.number = a.id + rowNumberInAllBlocks()
ORDER BY a.id DESC, b.number LIMIT 2;
