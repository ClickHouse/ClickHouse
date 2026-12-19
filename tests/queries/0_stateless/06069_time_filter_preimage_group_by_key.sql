-- https://github.com/ClickHouse/ClickHouse/issues/126724: a comparison of a group by key after aggregation reads the key

SET optimize_time_filter_with_preimage = 1;

DROP TABLE IF EXISTS dates;
CREATE TABLE dates (d Date) ENGINE = MergeTree ORDER BY d;
INSERT INTO dates SELECT toDate('2019-06-01') + number * 100 FROM numbers(10);

SELECT toYear(d) AS y, y = 2020, count() FROM dates GROUP BY y HAVING y >= 2020 ORDER BY y != 2020;
SELECT count() FROM (SELECT toYear(d) AS y, d FROM dates GROUP BY ROLLUP(y, d) HAVING y = 2020);
SELECT toYear(d) AS y, count() FROM dates GROUP BY y WITH ROLLUP HAVING y = 2020 SETTINGS group_by_use_nulls = 1;
SELECT sum(is_2020) FROM (SELECT toYear(d) AS y, y = 2020 AS is_2020 FROM dates GROUP BY ROLLUP(y, is_2020));
SELECT toYear(d) AS y, count() FROM remote('127.0.0.{1,2}', currentDatabase(), dates) GROUP BY y HAVING y = 2020;

-- before aggregation the rewrite still applies, also for an alias that having uses too
SELECT countIf(explain LIKE '%WHERE and(greaterOrEquals(%'), countIf(explain LIKE '%countIf(and(greaterOrEquals(%'), countIf(explain LIKE '%HAVING equals(toYear(%')
FROM (EXPLAIN SYNTAX run_query_tree_passes = 1 WITH toYear(d) = 2020 AS c SELECT toYear(d) AS y, countIf(y = 2020) FROM dates WHERE c GROUP BY y HAVING c);

DROP TABLE dates;
