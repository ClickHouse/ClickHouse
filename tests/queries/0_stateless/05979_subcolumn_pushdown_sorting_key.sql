-- A subcolumn of a column used by the sorting key (which can be longer than the primary key) must not be pushed down
-- into a subquery: reading in order matches the expressions of the sorting key, and `tup.a` does not match
-- `getSubcolumn(tup, 'a')`.

DROP TABLE IF EXISTS t_sorting_key;
DROP TABLE IF EXISTS t_no_key;

CREATE TABLE t_sorting_key (k UInt64, tup Tuple(a UInt64, b UInt64))
ENGINE = MergeTree PRIMARY KEY k ORDER BY (k, getSubcolumn(tup, 'a'));
CREATE TABLE t_no_key (k UInt64, tup Tuple(a UInt64, b UInt64))
ENGINE = MergeTree ORDER BY k;

INSERT INTO t_sorting_key SELECT intDiv(number, 500), (number % 500, number) FROM numbers(1000);
INSERT INTO t_no_key SELECT intDiv(number, 500), (number % 500, number) FROM numbers(1000);

-- The subquery keeps reading `tup` from the table with the sorting key, and reads `tup.a` from the other one.
SELECT countIf(explain LIKE '%column_name: tup.a,%') FROM (EXPLAIN QUERY TREE
    SELECT tup.a FROM (SELECT k, tup FROM t_sorting_key) WHERE k = 1 ORDER BY k, tup.a LIMIT 3
    SETTINGS optimize_push_subcolumns_into_subqueries = 1);
SELECT countIf(explain LIKE '%column_name: tup.a,%') FROM (EXPLAIN QUERY TREE
    SELECT tup.a FROM (SELECT k, tup FROM t_no_key) WHERE k = 1 ORDER BY k, tup.a LIMIT 3
    SETTINGS optimize_push_subcolumns_into_subqueries = 1);

SELECT tup.a FROM (SELECT k, tup FROM t_sorting_key) WHERE k = 1 ORDER BY k, tup.a LIMIT 3
SETTINGS optimize_push_subcolumns_into_subqueries = 1;

DROP TABLE t_sorting_key;
DROP TABLE t_no_key;
