-- The LogsQL dialect is translated without the knowledge of the column types. The translation
-- chooses the form of a numeric comparison and of a numeric value by the type of the column
-- during the analysis of the query: an integer column is compared as it is, so that
-- the primary key is used. The conversions of a `String` column to a string do nothing, and the analysis of indexes looks through them.

DROP TABLE IF EXISTS logs_typed;
CREATE TABLE logs_typed
(
    `_time` DateTime,
    `_msg` String,
    `k` UInt32,
    `i8` Int8,
    `u16` UInt16,
    `i32` Int32,
    `i64` Int64,
    `u64` UInt64,
    `n` Nullable(Int32),
    `f` Float64,
    `s` String,
    `ns` Nullable(String),
    `num_text` String
) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 100, auto_statistics_types = 'basic';

-- The last query of the test is answered from the statistics of the data part.
SET materialize_statistics_on_insert = 1;

INSERT INTO logs_typed SELECT
    toDateTime('2024-01-01 00:00:00') + number,
    concat('message ', toString(number)),
    number,
    number % 100 - 50,
    number % 1000,
    toInt32(number) - 5000,
    9007199254740993 + number,
    18446744073709551615 - number,
    if(number % 2 = 0, toInt32(number), NULL),
    number / 4,
    if(number % 3 = 0, '', concat('s', toString(number))),
    if(number % 5 = 0, NULL, toString(number)),
    if(number % 7 = 0, 'not a number', toString(number))
FROM numbers(10000);

SET enable_logsql_dialect = 1;
SET logsql_table = 'logs_typed';
SET dialect = 'logsql';

-- Comparisons of the primary key column use the primary key.
SET force_primary_key = 1;
k:=62 | count() as c;
k:>100 k:<=300 | count() as c;
k:range[100, 300) | count() as c;
k:>=9990 or k:<10 | count() as c;
k:<1000 !k:=500 | count() as c;
k:<1000 k:!=500 | count() as c;
k:=62 s:* | count() as c;
k:<100 | stats sum(u16) if (k:<10) as s, count() if (k:>=90) as c;
SET force_primary_key = 0;

-- A literal that does not fit the type of the column, a negative one for an unsigned column.
k:=4294967296 | count() as c;
k:>-1 | count() as c;
k:<-1 | count() as c;
i8:=-50 | count() as c;
i8:<-49 | count() as c;
i8:>1000 | count() as c;
u64:=18446744073709551615 | count() as c;
u64:>18446744073709551610 | count() as c;
i64:=9007199254740993 | count() as c;
i64:<9007199254740995 | count() as c;
i64:=-1 | count() as c;

-- A fractional literal and a floating point column are compared as before.
k:>99.5 k:<101.5 | count() as c;
f:=2.25 | count() as c;
f:>2499 | count() as c;

-- A Nullable column: a missing value does not match a comparison, so it matches the negation of the comparison.
n:=62 | count() as c;
n:<100 | count() as c;
!n:<100 | count() as c;
n:>=100 | count() as c;

-- Numbers in a String column are compared as numbers. The other values do not match a comparison,
-- so they match the negation of the comparison.
num_text:=62 | count() as c;
num_text:<100 | count() as c;
num_text:>=100 | count() as c;
!num_text:>=100 | count() as c;
!num_text:range[100, 300) | count() as c;
* | stats count() if (!num_text:=62) as not_62, count() if (!f:>2499.5) as not_greater;

-- String values: non-empty, empty, exact, prefix, word, regexp, for String and Nullable(String).
s:* | count() as c;
s:"" | count() as c;
s:=s62 | count() as c;
s:s62* | count() as c;
s:~"^s6[0-9]$" | count() as c;
ns:* | count() as c;
ns:"" | count() as c;
ns:=62 | count() as c;
ns:~"^6[0-9]$" | count() as c;
_msg:"message 62" | count() as c;

-- Sums and averages. The 64-bit values that are not exactly representable in Float64 are not skipped.
* | stats sum(i8) as s_i8, avg(i8) as a_i8, sum(u16) as s_u16, avg(u16) as a_u16;
* | stats sum(i32) as s_i32, avg(i32) as a_i32, sum(n) as s_n, avg(n) as a_n;
k:<2 | stats sum(i64) as s_i64, avg(i64) as a_i64, count() as c;
k:<2 | stats sum(u64) as s_u64, avg(u64) as a_u64;
* | stats sum(f) as s_f, avg(f) as a_f, sum(num_text) as s_text, avg(num_text) as a_text;
* | stats sum(u16, i32) as s, avg(u16, i32) as a;
k:<10 | stats median(i64) as m, quantile(0.5, u16) as q, max(i64) as mx;

-- Over no rows the sum and the average are NULL for every type, also with a condition and in groups.
k:=4294967296 | stats sum(i8) as s_i8, avg(u16) as a_u16, sum(i64) as s_i64, avg(n) as a_n, sum(num_text) as s_text, count() as c;
* | stats sum(i8) if (k:<0) as s_i8, avg(u16) if (k:<0) as a_u16, sum(u16) if (k:<3) as s_u16, avg(i64) if (k:<0) as a_i64;
k:<6 | stats by (i8) sum(u16) as s, sum(u16) if (k:>2) as s_if, avg(i8) as a | sort by (i8);

-- With no filter, the sum and the average of a narrow integer column are answered from the statistics
-- of the data parts, like in SQL: the query does not read the table.
SET use_statistics_for_sum_avg_aggregation = 1, optimize_use_projections = 1, optimize_use_implicit_projections = 1, enable_parallel_replicas = 0;
* | stats sum(i8) as from_statistics_sum, avg(u16) as from_statistics_avg, count() as c;

SET dialect = 'clickhouse';
SYSTEM FLUSH LOGS query_log;
SELECT read_rows < 100 FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND query LIKE '* | stats sum(i8) as from_statistics_sum%'
ORDER BY event_time_microseconds DESC LIMIT 1;

DROP TABLE logs_typed;

-- The columns of the other types. A number is a number in every one of them: a large integer that
-- has no exact Float64 is not skipped, and the values that are not numbers are.
SET allow_suspicious_low_cardinality_types = 1;
DROP TABLE IF EXISTS logs_other_types;
CREATE TABLE logs_other_types
(
    `_time` DateTime,
    `_msg` String,
    `lc` LowCardinality(Int64),
    `lcn` LowCardinality(Nullable(Int64)),
    `d` Dynamic,
    `v` Variant(Int64, String),
    `i128` Int128,
    `u256` UInt256,
    `dec` Decimal(38, 0),
    `lcs` LowCardinality(String),
    `nlcs` LowCardinality(Nullable(String)),
    `b` Bool
) ENGINE = MergeTree ORDER BY _time;

INSERT INTO logs_other_types VALUES
    ('2024-01-01 00:00:00', 'a', 9007199254740993, 9007199254740993, 9007199254740993, 9007199254740993, 9007199254740993, 9007199254740993, 9007199254740993, '9007199254740993', '9007199254740993', true),
    ('2024-01-01 00:00:01', 'b', 1, 1, 1.5, 1, 1, 1, 1, '1', '1', true),
    ('2024-01-01 00:00:02', 'c', 0, NULL, 'text', 'text', 0, 0, 0, 'text', NULL, false);

SET logsql_table = 'logs_other_types';
SET dialect = 'logsql';

* | stats sum(lc) as s_lc, avg(lc) as a_lc, sum(lcn) as s_lcn, avg(lcn) as a_lcn, count() as c;
* | stats sum(d) as s_d, avg(d) as a_d, sum(v) as s_v, avg(v) as a_v;
* | stats sum(i128) as s_i128, avg(i128) as a_i128, sum(u256) as s_u256, avg(u256) as a_u256, sum(dec) as s_dec, avg(dec) as a_dec;
* | stats sum(lcs) as s_lcs, avg(lcs) as a_lcs, sum(nlcs) as s_nlcs, avg(nlcs) as a_nlcs, sum(b) as s_b;
* | stats median(lc) as m_lc, median(d) as m_d, quantile(0.5, i128) as q_i128;
_msg:c | stats sum(lcn) as s_lcn, avg(v) as a_v, sum(lcs) as s_lcs, count() as c;

-- A subquery of `contains_any`, `contains_all` and `in` is a scalar subquery in the translation, and it is executed
-- while the query is analyzed. The pipes after it choose the form of an expression by the type of a column as usual.
* | stats count() if (_msg:contains_any(* | fields _msg)) as c | filter c:>0;
* | stats count() if (_msg:contains_any(* | fields _msg)) as c | stats sum(c) as s;
* | stats count() if (_msg:contains_all(_msg:a | fields _msg)) as c | filter c:>0 | stats sum(c) as s, max(c) as m;
_msg:contains_any(_msg:b | fields _msg) | stats sum(lc) as s_lc, count() as c | filter s_lc:>0;
lcs:in(* | fields lcs) | filter lc:>0 | stats sum(lc) as s_lc, count() as c;

SET dialect = 'clickhouse';
DROP TABLE logs_other_types;
