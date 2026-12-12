-- The `stats` pipe right after a `math` pipe knows what the `math` pipe calculates. The sum and the average
-- of a field that is a column of 8-bit or 16-bit integers plus an integer constant are calculated from the
-- sum of the column and the number of rows: the result is the same, the sums of all such fields share one
-- sum of the column, and without a filter the query is answered from the statistics of the data parts.
-- Every LogsQL query below is followed by the same query in SQL.

DROP TABLE IF EXISTS logs_math;
CREATE TABLE logs_math
(
    `_time` DateTime,
    `_msg` String,
    `k` UInt32,
    `i8` Int8,
    `u16` UInt16,
    `i32` Int32,
    `n` Nullable(Int16),
    `s` String
) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 100, auto_statistics_types = 'basic';

-- The last query of the test is answered from the statistics of the data part.
SET materialize_statistics_on_insert = 1;

INSERT INTO logs_math SELECT
    toDateTime('2024-01-01 00:00:00') + number,
    concat('message ', toString(number)),
    number,
    number % 100 - 50,
    number % 1000,
    toInt32(number) - 5000,
    if(number % 2 = 0, toInt16(number % 100), NULL),
    toString(number)
FROM numbers(10000);

SET enable_logsql_dialect = 1;
SET logsql_table = 'logs_math';

SELECT 'a column plus or minus a constant';
SET dialect = 'logsql';
* | math u16+1 x1, u16+2 x2, 3+u16 x3, u16-4 x4, i8-1 y, i8+65535 z | stats sum(x1) s1, sum(x2) s2, sum(x3) s3, sum(x4) s4, sum(y) sy, sum(z) sz, avg(x1) a1, avg(y) ay;
SET dialect = 'clickhouse';
SELECT toFloat64(sum(u16 + 1)), toFloat64(sum(u16 + 2)), toFloat64(sum(3 + u16)), toFloat64(sum(u16 - 4)), toFloat64(sum(i8 - 1)), toFloat64(sum(i8 + 65535)), avg(u16 + 1), avg(i8 - 1) FROM logs_math;

SELECT 'a filter, groups and conditions';
SET dialect = 'logsql';
k:<1000 | math u16+10 x | stats by (i8) sum(x) s, avg(x) a, sum(x) if (k:>500) sif, avg(x) if (k:>2000) aif | sort by (i8) | limit 3;
SET dialect = 'clickhouse';
SELECT i8, toFloat64(sum(u16 + 10)), avg(u16 + 10), toFloat64(sumIf(u16 + 10, k > 500)), if(countIf(k > 2000) = 0, NULL, avgIf(u16 + 10, k > 2000)) FROM logs_math WHERE k < 1000 GROUP BY i8 ORDER BY i8 LIMIT 3;

SELECT 'no rows';
SET dialect = 'logsql';
k:=4294967295 | math u16+1 x | stats sum(x) s, avg(x) a, count() c;
SET dialect = 'clickhouse';

SELECT 'a limit before the math pipe';
SET dialect = 'logsql';
* | sort by (k) | limit 10 | math u16+1 x | stats sum(x) s, avg(x) a, count() c;
SET dialect = 'clickhouse';
SELECT toFloat64(sum(u16 + 1)), avg(u16 + 1), count() FROM (SELECT * FROM logs_math ORDER BY k LIMIT 10);

SELECT 'the columns of other types and other expressions are calculated as before';
SET dialect = 'logsql';
* | math i32+1 a, n+1 b, u16+65536 c, u16+0.5 d, u16*2 e, u16+1+2 f, u16-i8 g | stats sum(a) sa, sum(b) sb, avg(b) ab, sum(c) sc, sum(d) sd, sum(e) se, sum(f) sf, sum(g) sg;
SET dialect = 'clickhouse';
SELECT toFloat64(sum(i32 + 1)), toFloat64(sum(n + 1)), avg(n + 1), toFloat64(sum(u16 + 65536)), sum(u16 + 0.5), toFloat64(sum(u16 * 2)), toFloat64(sum(u16 + 1 + 2)), toFloat64(sum(u16 - i8)) FROM logs_math;

SELECT 'the field replaces the column it is calculated from';
SET dialect = 'logsql';
* | math u16+1 u16 | stats sum(u16) s, avg(u16) a;
SET dialect = 'clickhouse';
SELECT toFloat64(sum(u16 + 1)), avg(u16 + 1) FROM logs_math;

SELECT 'a field calculated from another field of the same pipe';
SET dialect = 'logsql';
* | math u16+1 a, a+1 b | stats sum(a) sa, sum(b) sb;
SET dialect = 'clickhouse';
SELECT toFloat64(sum(u16 + 1)), toFloat64(sum(u16 + 2)) FROM logs_math;

SELECT 'the name of the column is a key of the stats pipe';
SET dialect = 'logsql';
* | math u16+1 x | stats by (u16:500) sum(x) s, avg(x) a | sort by (u16);
SET dialect = 'clickhouse';
SELECT intDiv(u16, 500) * 500 AS bucket, toFloat64(sum(u16 + 1)), avg(u16 + 1) FROM logs_math GROUP BY bucket ORDER BY bucket;

SELECT 'the name of the column or of the field is a result of the stats pipe';
SET dialect = 'logsql';
* | math u16+1 x | stats sum(x) as s, count() as u16;
* | math u16+1 x | stats count() as u16, sum(x) as s;
* | math u16+1 x | stats sum(x) as x;
SET dialect = 'clickhouse';
SELECT toFloat64(sum(u16 + 1)), count() FROM logs_math;

SELECT 'the field is a key of the stats pipe';
SET dialect = 'logsql';
* | math i8+1 x | stats by (x) sum(x) s, sum(u16) t | sort by (s) | limit 3;
SET dialect = 'clickhouse';
SELECT i8 + 1 AS x, toFloat64(sum(i8 + 1)) AS s, toFloat64(sum(u16)) FROM logs_math GROUP BY x ORDER BY s LIMIT 3;

SELECT 'a pipe between the math pipe and the stats pipe';
SET dialect = 'logsql';
* | math u16+1 x | filter k:<10 | stats sum(x) s;
* | math u16+1 x | sort by (k) | limit 10 | stats sum(x) s;
* | math u16+1 x | math x+1 y | stats sum(x) sx, sum(y) sy;
SET dialect = 'clickhouse';
SELECT toFloat64(sumIf(u16 + 1, k < 10)), toFloat64(sum(u16 + 1)), toFloat64(sum(u16 + 2)) FROM logs_math;

SELECT 'a stats pipe inside a filter of a stats pipe';
SET dialect = 'logsql';
k:<100 | math u16+1 x | stats by (i8) sum(x) if (k:in(k:<3 | math u16+1 i8 | stats sum(i8) as k)) s1, sum(x) s2, count() if (k:in(k:<50 | math i8+100 z | stats by (k) sum(z) as q | fields k)) c | filter s1:>0;
SET dialect = 'clickhouse';
SELECT i8, toFloat64(sumIf(u16 + 1, k IN (SELECT sum(u16 + 1) FROM logs_math WHERE k < 3))) AS s1, toFloat64(sum(u16 + 1)) AS s2, countIf(k < 50) FROM logs_math WHERE k < 100 GROUP BY i8 HAVING s1 > 0;

-- With no filter, the sums of the fields are answered from the statistics of the data parts, like the sum of
-- the column itself and like `sum(u16 + 1)` in SQL: the query does not read the table.
SELECT 'from the statistics';
SET use_statistics_for_sum_avg_aggregation = 1, optimize_use_projections = 1, optimize_use_implicit_projections = 1, enable_parallel_replicas = 0;
SET dialect = 'logsql';
* | math u16+1 x1, u16+2 x2, i8-3 y | stats sum(x1) as from_statistics_x1, sum(x2) as s2, sum(y) as sy, avg(x1) as a1, count() as c;

SET dialect = 'clickhouse';
SYSTEM FLUSH LOGS query_log;
SELECT read_rows < 100 FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND query LIKE '* | math u16+1 x1, u16+2 x2, i8-3 y | stats sum(x1) as from_statistics_x1%'
ORDER BY event_time_microseconds DESC LIMIT 1;

DROP TABLE logs_math;
