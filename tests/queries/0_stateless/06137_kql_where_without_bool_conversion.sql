-- The Kusto dialect presents a predicate as a `bool`: `print 1 < 2` answers `true`, which the
-- translation gets from a `toBool` around the comparison. A `where` only tests its predicate,
-- and the conversion used to hide the comparisons from the analysis of the primary key:
-- https://github.com/ClickHouse/ClickHouse/issues/124387

DROP TABLE IF EXISTS kql_where;
CREATE TABLE kql_where (k UInt32, s String, v Nullable(Int32)) ENGINE = MergeTree ORDER BY k;
INSERT INTO kql_where SELECT number % 100, toString(number), if(number % 3 = 0, NULL, number) FROM numbers(10000);

SET enable_kusto_dialect = 1;
SET dialect = 'kusto';

-- Every query below fails with `INDEX_NOT_USED` unless its filter is analyzed by the primary key.
SET force_primary_key = 1;

print '-- a comparison --';
kql_where | where k == 5 | count;

print '-- a conjunction and a range --';
kql_where | where k >= 5 and k < 8 and s != '5' | count;

print '-- parentheses, where each group is an expression of its own --';
kql_where | where (k == 5) and ((s == '5') or not(s == '105')) | count;

print '-- a negation --';
kql_where | where not(k != 7) | count;

print '-- a disjunction --';
kql_where | where (k == 5) or (k == 6) | count;

print '-- a set --';
kql_where | where k in (5, 6, 7) | count;

print '-- two filters in a row --';
kql_where | where k == 5 | where s != '5' | count;

print '-- a filter after an aggregation and a filter before it --';
kql_where | where k < 10 | summarize c = count() by k | where c == 100 and k > 7 | sort by k asc;

SET force_primary_key = 0;

print '-- NULL is neither true nor false, with and without a negation --';
kql_where | where k == 5 and v > 5000 | count;
kql_where | where k == 5 and not(v > 5000) | count;
kql_where | where k == 5 and isnull(v) | count;

print '-- a predicate outside of a filter is still a bool --';
kql_where | where k == 5 and s == '5' | project same = (k == 5), other = (k != 5 or s == '6'), negated = not(k == 5);
kql_where | where k == 5 | summarize matched = countif(v > 5000), missing = countif(isnull(v)) by big = (v > 5000) | sort by big asc;

print '-- a conversion that the query asks for stays --';
kql_where | where k == 5 and tobool(s) | count;
kql_where | where tobool(k) and k < 2 | count;

SET dialect = 'clickhouse';
DROP TABLE kql_where;
