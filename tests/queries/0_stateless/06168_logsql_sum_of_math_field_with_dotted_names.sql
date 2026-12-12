-- The `stats` pipe right after a `math` pipe calculates the sum of a field that is a column plus a constant
-- from the sum of the column. It refers to the column by its name, so the column must keep its name after
-- the `math` pipe. It does not when a result of the `math` pipe is a part of the name of the column that ends
-- before a dot: the column `a.b` next to a result `a` gets the name qualified with the name of the table, and
-- a result `tup` replaces the column `tup` whose element is `tup.e`. Such fields are calculated as before.
-- Every LogsQL query below is followed by the same query in SQL.

DROP TABLE IF EXISTS logs_dotted;
CREATE TABLE logs_dotted
(
    `k` UInt32,
    `a.b` UInt16,
    `x` UInt16,
    `x.y` UInt32,
    `p.q` UInt32,
    `d.e.f` UInt16,
    `tup` Tuple(e UInt16, f Tuple(g UInt16))
) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = 'basic';

-- The last query of the test is answered from the statistics of the data part.
SET materialize_statistics_on_insert = 1;

INSERT INTO logs_dotted SELECT
    number,
    number % 1000,
    number % 7,
    number * 3,
    number + 100000,
    number % 500,
    (number % 300, tuple(number % 11))
FROM numbers(10000);

SET enable_logsql_dialect = 1;
SET logsql_table = 'logs_dotted';

SELECT 'the result is the first part of the name of the column';
SET dialect = 'logsql';
* | math a.b+1 a | stats sum(a) s, avg(a) v;
* | math a.b+1 a | stats by (x) sum(a) s, avg(a) v, sum(a) if (k:<5000) sif | sort by (x) | limit 2;
k:<100 | math a.b+1 a | stats sum(a) s, avg(a) v;
SET dialect = 'clickhouse';
SELECT toFloat64(sum(`a.b` + 1)), avg(`a.b` + 1) FROM logs_dotted;
SELECT x, toFloat64(sum(`a.b` + 1)), avg(`a.b` + 1), toFloat64(sumIf(`a.b` + 1, k < 5000)) FROM logs_dotted GROUP BY x ORDER BY x LIMIT 2;
SELECT toFloat64(sum(`a.b` + 1)), avg(`a.b` + 1) FROM logs_dotted WHERE k < 100;

SELECT 'another result of the same pipe is the first part of the name of the column';
SET dialect = 'logsql';
* | math a.b+1 c, x+2 a | stats sum(c) sc, avg(c) vc, sum(a) sa;
* | math x+2 a, a.b+1 c | stats sum(c) sc, avg(c) vc, sum(a) sa;
SET dialect = 'clickhouse';
SELECT toFloat64(sum(`a.b` + 1)), avg(`a.b` + 1), toFloat64(sum(x + 2)) FROM logs_dotted;

SELECT 'a column of wider integers';
SET dialect = 'logsql';
* | math p.q+1 p | stats sum(p) s, avg(p) v;
* | math x.y+1 x | stats sum(x) s, avg(x) v;
SET dialect = 'clickhouse';
SELECT toFloat64(sum(`p.q` + 1)), avg(`p.q` + 1) FROM logs_dotted;
SELECT toFloat64(sum(`x.y` + 1)), avg(`x.y` + 1) FROM logs_dotted;

SELECT 'a name of three parts';
SET dialect = 'logsql';
* | math d.e.f+1 d | stats sum(d) s, avg(d) v;
* | math d.e.f+1 d.e | stats sum(d.e) s, avg(d.e) v;
SET dialect = 'clickhouse';
SELECT toFloat64(sum(`d.e.f` + 1)), avg(`d.e.f` + 1) FROM logs_dotted;

SELECT 'an element of a tuple';
SET dialect = 'logsql';
* | math tup.e+1 tup | stats sum(tup) s, avg(tup) v;
* | math tup.f.g+1 tup | stats sum(tup) s, avg(tup) v;
* | math tup.f.g+1 tup.f | stats sum(tup.f) s, avg(tup.f) v;
SET dialect = 'clickhouse';
SELECT toFloat64(sum(tup.e + 1)), avg(tup.e + 1) FROM logs_dotted;
SELECT toFloat64(sum(tup.f.g + 1)), avg(tup.f.g + 1) FROM logs_dotted;

SELECT 'the result is not such a part of the name of the column';
SET dialect = 'logsql';
* | math a.b+1 b, a.b+2 a.c, a.b+3 a.b.c, x+4 x.y, tup.e+5 e, d.e.f+6 f | stats sum(b) s1, sum(a.c) s2, sum(a.b.c) s3, sum(x.y) s4, sum(e) s5, sum(f) s6, avg(b) v1;
* | math a.b+1 a.b | stats sum(a.b) s, avg(a.b) v;
SET dialect = 'clickhouse';
SELECT toFloat64(sum(`a.b` + 1)), toFloat64(sum(`a.b` + 2)), toFloat64(sum(`a.b` + 3)), toFloat64(sum(x + 4)), toFloat64(sum(tup.e + 5)), toFloat64(sum(`d.e.f` + 6)), avg(`a.b` + 1) FROM logs_dotted;
SELECT toFloat64(sum(`a.b` + 1)), avg(`a.b` + 1) FROM logs_dotted;

-- A column with a dot in its name keeps the optimization when no result is a part of its name: with no
-- filter, the sums of the fields are answered from the statistics of the data part.
SELECT 'from the statistics';
SET use_statistics_for_sum_avg_aggregation = 1, optimize_use_projections = 1, optimize_use_implicit_projections = 1, enable_parallel_replicas = 0;
SET dialect = 'logsql';
* | math a.b+1 b, a.b+2 a.c, d.e.f+6 f | stats sum(b) as from_statistics_dotted, sum(a.c) as s2, sum(f) as s6, avg(b) as v1, count() as c;

SET dialect = 'clickhouse';
SYSTEM FLUSH LOGS query_log;
SELECT read_rows < 100 FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND query LIKE '* | math a.b+1 b, a.b+2 a.c, d.e.f+6 f | stats sum(b) as from_statistics_dotted%'
ORDER BY event_time_microseconds DESC LIMIT 1;

DROP TABLE logs_dotted;
