-- Tags: shard

-- `rows_before_limit_at_least` counts the rows that reach the `LIMIT`, not the rows below a processor that filters,
-- aggregates, joins or deduplicates them.

SET exact_rows_before_limit = 1, output_format_write_statistics = 0, query_plan_join_swap_table = 'false';
SET format_template_row_format = '${0:Raw}';
SET format_template_resultset_format = '${data}${rows_before_limit:Raw}\n', format_template_rows_between_delimiter = '';

-- Filters: WHERE, HAVING, QUALIFY.
SELECT '', x FROM (SELECT number AS x FROM numbers(20) LIMIT 1 BY x % 10) WHERE x < 5 LIMIT 1 FORMAT Template;
SELECT '', k FROM (SELECT number % 7 AS k FROM numbers(20) LIMIT 1 BY number) GROUP BY k HAVING k < 3 LIMIT 1
FORMAT Template;
SELECT '', x FROM (SELECT number AS x FROM numbers(20) LIMIT 1 BY number) QUALIFY row_number() OVER (ORDER BY x) <= 5
LIMIT 1 FORMAT Template;

-- Aggregation.
SELECT '', k FROM (SELECT number % 7 AS k FROM numbers(20) LIMIT 1 BY number) GROUP BY k LIMIT 1 FORMAT Template;
SELECT '', count() FROM (SELECT number FROM numbers(20) LIMIT 1 BY number) LIMIT 1 FORMAT Template;
SELECT '', k FROM (SELECT number % 7 AS k FROM numbers(20)) GROUP BY k LIMIT 1
SETTINGS force_aggregation_in_order = 1 FORMAT Template;
SELECT '', uniqExact(x) FROM (SELECT number AS x FROM numbers(20) LIMIT 1 BY number) LIMIT 1
SETTINGS optimize_uniq_exact_radix_partitioning = 1, max_threads = 4 FORMAT Template;

-- Joins.
SELECT '', 1 FROM (SELECT number % 7 AS k FROM numbers(10) LIMIT 1 BY number) AS l
INNER JOIN (SELECT number % 7 AS k FROM numbers(35)) AS r ON l.k = r.k
LIMIT 1 SETTINGS join_algorithm = 'hash' FORMAT Template;
SELECT '', 1 FROM (SELECT number % 7 AS k FROM numbers(10) LIMIT 1 BY number) AS l
LEFT JOIN (SELECT number % 7 AS k FROM remote('127.0.0.{2,3}', numbers(35))) AS r ON l.k = r.k
LIMIT 1 SETTINGS join_algorithm = 'hash', prefer_localhost_replica = 0 FORMAT Template;
SELECT '', 1 FROM (SELECT number % 7 AS k FROM numbers(10) LIMIT 1 BY number) AS l
LEFT SEMI JOIN (SELECT number % 7 AS k FROM numbers(3)) AS r ON l.k = r.k
LIMIT 1 SETTINGS join_algorithm = 'hash' FORMAT Template;
SELECT '', 1 FROM (SELECT number % 7 AS k FROM numbers(10) LIMIT 1 BY number) AS l
INNER JOIN (SELECT number % 7 AS k FROM numbers(35) LIMIT 1 BY number) AS r ON l.k = r.k
LIMIT 1 SETTINGS join_algorithm = 'full_sorting_merge' FORMAT Template;
SELECT '', 1 FROM (SELECT number % 7 AS k FROM numbers(10)) AS l
INNER JOIN (SELECT number % 7 AS k FROM numbers(35)) AS r ON l.k = r.k
LIMIT 1 SETTINGS join_algorithm = 'full_sorting_merge' FORMAT Template;
SELECT '', 1 FROM (SELECT number AS x FROM numbers(10) LIMIT 1 BY number) AS l
PASTE JOIN (SELECT number AS y FROM numbers(3) LIMIT 1 BY number) AS r
LIMIT 1 FORMAT Template;
SELECT '', 1 FROM (SELECT number AS x FROM numbers(10) LIMIT 1 BY number) AS l
INNER JOIN (SELECT number AS y, number + 5 AS z FROM numbers(8) LIMIT 1 BY number) AS r ON l.x > r.y AND l.x < r.z
LIMIT 1 SETTINGS join_algorithm = 'inequality' FORMAT Template;
SELECT '', 1 FROM (SELECT number AS x FROM numbers(10) LIMIT 1 BY number) AS l
LEFT JOIN (SELECT number AS y FROM numbers(5) LIMIT 1 BY number) AS r ON l.x < r.y + 100
LIMIT 1 SETTINGS join_algorithm = 'direct,parallel_hash,hash' FORMAT Template;
SELECT '', 1 FROM (SELECT number % 7 AS k FROM numbers(10) LIMIT 1 BY number) AS a
INNER JOIN (SELECT number % 7 AS k FROM numbers(14) LIMIT 1 BY number) AS b ON a.k = b.k
INNER JOIN (SELECT number % 7 AS k FROM numbers(21) LIMIT 1 BY number) AS c ON b.k = c.k
LIMIT 1 SETTINGS join_algorithm = 'full_sorting_merge', query_plan_join_multiway_merge = 1 FORMAT Template;

-- DISTINCT, INTERSECT, EXCEPT.
SELECT DISTINCT '', k FROM (SELECT number % 7 AS k FROM numbers(20) LIMIT 1 BY number) LIMIT 1
SETTINGS max_bytes_before_external_distinct = 0, max_bytes_ratio_before_external_distinct = 0 FORMAT Template;
SELECT DISTINCT '', x FROM (SELECT number % 7 AS x FROM numbers(20) ORDER BY x LIMIT 2 BY x) LIMIT 1
SETTINGS optimize_distinct_in_order = 1 FORMAT Template;
SELECT '' FROM ((SELECT number AS x FROM numbers(20) LIMIT 1 BY number) INTERSECT (SELECT number FROM numbers(5) LIMIT 1 BY number))
LIMIT 1
FORMAT Template;
SELECT '' FROM ((SELECT number AS x FROM numbers(20) LIMIT 1 BY number) EXCEPT (SELECT number FROM numbers(5) LIMIT 1 BY number))
LIMIT 1
FORMAT Template;

-- Over a remote source: DISTINCT and GROUP BY on the initiator.
SELECT DISTINCT '', number % 7 FROM remote('127.0.0.{2,3}', numbers(20)) LIMIT 1 FORMAT Template;
SELECT '', k FROM (SELECT number % 7 AS k FROM remote('127.0.0.{2,3}', numbers(20))) GROUP BY k LIMIT 1 FORMAT Template;

-- Negative LIMIT BY.
SELECT '', number FROM numbers(50) ORDER BY number % 10, number LIMIT -1 BY number % 10 LIMIT 3 FORMAT Template;
SELECT '', x FROM (SELECT number AS x FROM numbers(20) LIMIT 1 BY number) LIMIT -1 BY x % 3 LIMIT 1 FORMAT Template;

-- UNION ALL branches merged into one LIMIT input, only one of them with a LIMIT BY.
SELECT '' FROM (SELECT number FROM numbers(10) LIMIT 1 BY number % 10 UNION ALL
SELECT number FROM (SELECT number FROM numbers(20) LIMIT 1 BY number % 10) WHERE number < 3) LIMIT 1
SETTINGS max_streams_for_union_step = 1 FORMAT Template;
SELECT '', row_number() OVER () FROM (SELECT number FROM numbers(10) LIMIT 1 BY number % 10 UNION ALL
SELECT number FROM (SELECT number FROM numbers(20) LIMIT 1 BY number % 10) WHERE number < 3) LIMIT 1 FORMAT Template;
SELECT '', row_number() OVER () FROM (SELECT number FROM numbers(10) LIMIT 1 BY number % 10 UNION ALL
SELECT number FROM numbers(5)) LIMIT 1 FORMAT Template;
SELECT '' FROM (SELECT number FROM numbers(10) LIMIT 1 BY number % 10 UNION ALL (SELECT number FROM numbers(20) LIMIT 3))
LIMIT 1 SETTINGS max_streams_for_union_step = 1 FORMAT Template;
SELECT '' FROM ((SELECT number FROM numbers(10) ORDER BY number) UNION ALL (SELECT number FROM numbers(20) WHERE number < 3))
LIMIT 1 SETTINGS max_streams_for_union_step = 1 FORMAT Template;
SELECT '' FROM (SELECT number FROM numbers(10) LIMIT 1 BY number % 10 UNION ALL
SELECT number % 3 AS k FROM remote('127.0.0.{2,3}', numbers(20)) GROUP BY k) LIMIT 1
SETTINGS max_streams_for_union_step = 1 FORMAT Template;
SELECT '' FROM (SELECT number FROM numbers(10) LIMIT 1 BY number % 10 UNION ALL
SELECT k FROM (SELECT number % 3 AS k FROM numbers(20) GROUP BY k WITH TOTALS HAVING k < 2)) LIMIT 1
SETTINGS max_streams_for_union_step = 1 FORMAT Template;
SELECT '' FROM (SELECT number FROM numbers(10) LIMIT 1 BY number % 10 UNION ALL
(SELECT number FROM numbers(20) ORDER BY number LIMIT UNTIL number >= 3)) LIMIT 1
SETTINGS max_streams_for_union_step = 1 FORMAT Template;

-- Without exact_rows_before_limit, with the aggregation output in one block.
SELECT '', k FROM (SELECT number % 7 AS k FROM numbers(20) LIMIT 1 BY number) GROUP BY k LIMIT 1
SETTINGS exact_rows_before_limit = 0, max_threads = 1, max_block_size = 65536, group_by_two_level_threshold = 0,
max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0 FORMAT Template;

-- Unchanged: LIMIT BY of the same query, a window function, ARRAY JOIN.
SELECT '', number FROM numbers(50) ORDER BY number % 10, number LIMIT 1 BY number % 10 LIMIT 3 FORMAT Template;
SELECT '', x, row_number() OVER () FROM (SELECT number AS x FROM numbers(20) LIMIT 1 BY number) LIMIT 1 FORMAT Template;
SELECT '', x FROM (SELECT number AS x FROM numbers(20) LIMIT 1 BY number) ARRAY JOIN [1, 2] AS a LIMIT 1 FORMAT Template;
