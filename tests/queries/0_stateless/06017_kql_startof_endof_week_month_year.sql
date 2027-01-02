-- `startofweek` and `endofweek` used to fail on the signed week mode, and `endofweek`, `endofmonth`
-- and `endofyear` on the `Date` returned by the truncation.

SET enable_kusto_dialect = 1;
SET dialect = 'kusto';

print startofweek(datetime(2024-01-07)), endofweek(datetime(2024-01-07));
print startofweek(datetime(2024-01-13 23:59:59.9999999), 1), endofweek(datetime(2024-01-13 23:59:59.9999999), -1);
print endofmonth(datetime(2024-02-10)), endofyear(datetime(2024-02-10));

SET dialect = 'clickhouse';

DROP TABLE IF EXISTS t_kql_start_end_of;
CREATE TABLE t_kql_start_end_of
(
    id UInt8,
    dt DateTime('America/New_York'),
    d Date,
    d32 Date32,
    d_n Nullable(Date)
) ENGINE = Memory;

INSERT INTO t_kql_start_end_of VALUES
    (1, '2024-01-13 23:30:00', '2024-01-13', '2024-01-13', '2024-02-29'),
    (2, '2024-01-14 00:30:00', '2024-01-14', '2024-01-14', NULL);

SET dialect = 'kusto';

t_kql_start_end_of | project id, startofweek(dt), endofweek(dt), startofmonth(dt), endofmonth(dt), startofyear(dt), endofyear(dt) | sort by id asc;
-- the result keeps the time zone of the argument
t_kql_start_end_of | project id, startofweek(dt) == datetime(2024-01-07 05:00:00), endofmonth(dt) == datetime(2024-02-01 04:59:59.9999999) | sort by id asc;
t_kql_start_end_of | project id, startofweek(d), endofweek(d), endofmonth(d), endofyear(d, -1) | sort by id asc;
t_kql_start_end_of | project id, startofweek(d32), endofweek(d32, 1) | sort by id asc;
t_kql_start_end_of | project id, endofweek(d_n), endofmonth(d_n), startofyear(d_n) | sort by id asc;

SET dialect = 'clickhouse';

DROP TABLE t_kql_start_end_of;

-- a period starting in a midnight DST gap
CREATE TABLE t_kql_start_end_of_dst
(
    sao DateTime64(7, 'America/Sao_Paulo'),
    cairo DateTime64(7, 'Africa/Cairo'),
    kathmandu DateTime64(7, 'Asia/Kathmandu')
) ENGINE = Memory;

INSERT INTO t_kql_start_end_of_dst VALUES ('2018-11-05 12:00:00', '2014-08-15 12:00:00', '1986-07-15 12:00:00');

SET dialect = 'kusto';

t_kql_start_end_of_dst | project endofweek(sao), endofmonth(cairo), endofyear(kathmandu);

-- nested calls do not grow the query exponentially
print startofmonth(startofmonth(startofmonth(startofmonth(startofmonth(startofmonth(startofmonth(startofmonth(startofmonth(startofmonth(startofmonth(startofmonth(datetime(2024-01-13)))))))))))));

-- null in, null out
print startofweek(null), startofmonth(null), startofyear(null), endofweek(null), endofmonth(null), endofyear(null);
print startofmonth(datetime(2024-01-13), null);

-- default column names
print dt = datetime(2024-01-13) | summarize count() by startofmonth(dt) | project dt;
print dt = datetime(2024-01-13) | summarize startofmonth(max(dt)), startofyear(max(dt)) | project toStartOfMonth_, toStartOfYear_;
-- an argument that names an aggregate or a column of the same step
print dt = datetime(2024-01-13) | summarize m = max(dt), startofmonth(m), y = startofyear(m), w = endofweek(m);
print dt = datetime(2024-01-13) | project m = dt + 40d, s = startofmonth(m), d = startofmonth(dt);
-- a sort key over an aggregate of the previous step
print dt = datetime(2024-01-13) | summarize m = max(dt) | sort by startofmonth(m) asc;
print dt = datetime(2024-01-13) | summarize m = max(dt) | top 1 by endofmonth(m) asc;

SET dialect = 'clickhouse';

DROP TABLE t_kql_start_end_of_dst;

-- a time zone carried by a `Dynamic` or `Variant` value
CREATE TABLE t_kql_start_end_of_dynamic
(
    id UInt8,
    d Dynamic,
    v Variant(String, DateTime64(7, 'Asia/Tokyo'))
) ENGINE = Memory;

INSERT INTO t_kql_start_end_of_dynamic VALUES
    (1, toDateTime64('2024-01-01 00:30:00', 7, 'Asia/Tokyo'), toDateTime64('2024-01-01 00:30:00', 7, 'Asia/Tokyo')),
    (2, toDateTime64('2024-01-13 23:30:00', 7, 'America/New_York'), toDateTime64('2024-12-31 23:30:00', 7, 'Asia/Tokyo')),
    (3, NULL, NULL);

SET session_timezone = 'UTC';
SET dialect = 'kusto';

t_kql_start_end_of_dynamic | project id, startofmonth(d), startofyear(d), isnull(endofmonth(d)), isnull(endofyear(d)), startofmonth(d) <= d, endofyear(d) >= d | sort by id asc;
t_kql_start_end_of_dynamic | project id, startofmonth(v), startofyear(v), isnull(endofmonth(v)), isnull(endofyear(v)), startofmonth(v) <= v, endofyear(v) >= v | sort by id asc;

SET dialect = 'clickhouse';

DROP TABLE t_kql_start_end_of_dynamic;

-- dates after 2106 and `enable_extended_results_for_datetime_functions`
CREATE TABLE t_kql_start_end_of_far (d Date) ENGINE = Memory;
INSERT INTO t_kql_start_end_of_far VALUES ('2110-06-15');
CREATE TABLE t_kql_start_end_of_last_date (d Date) ENGINE = Memory;
INSERT INTO t_kql_start_end_of_last_date VALUES ('2149-06-01');
CREATE TABLE t_kql_start_end_of_last_datetime (dt DateTime('UTC')) ENGINE = Memory;
INSERT INTO t_kql_start_end_of_last_datetime VALUES ('2106-02-01');
CREATE TABLE t_kql_start_end_of_far_dynamic (id UInt8, d Dynamic, v Variant(String, DateTime64(7, 'Asia/Tokyo'))) ENGINE = Memory;
INSERT INTO t_kql_start_end_of_far_dynamic VALUES
    (1, toDateTime64('2110-06-15', 7, 'Asia/Tokyo'), toDateTime64('2110-06-15', 7, 'Asia/Tokyo')),
    (2, toDate('2110-06-15'), toDateTime64('2140-12-31 23:30:00', 7, 'Asia/Tokyo')),
    (3, toDateTime64('2110-03-12 12:00:00', 7, 'America/Havana'), toDateTime64('2110-06-01 00:30:00', 7, 'Asia/Tokyo'));

SET dialect = 'kusto';

t_kql_start_end_of_far | project startofmonth(d), startofyear(d), endofmonth(d);
print startofmonth(datetime(2110-06-15)), endofyear(datetime(2110-06-15));
SET to_start_of_interval_preserves_argument_type = 0;
t_kql_start_end_of_far | project startofmonth(d), startofyear(d), endofmonth(d);
print startofmonth(datetime(2110-06-15)), endofyear(datetime(2110-06-15));
t_kql_start_end_of_far_dynamic | project id, startofmonth(d), startofyear(d), endofmonth(d) | sort by id asc;
t_kql_start_end_of_far_dynamic | project id, startofmonth(v), startofyear(v), endofmonth(v) | sort by id asc;
-- both compatibility settings narrow the truncated value; the week of the third `d` starts in a DST gap
SET function_date_trunc_return_type_behavior = 1;
t_kql_start_end_of_far_dynamic | project id, startofweek(d), startofmonth(d), startofyear(d), endofmonth(d), endofyear(d) | sort by id asc;
t_kql_start_end_of_far_dynamic | project id, startofweek(v), startofmonth(v), startofyear(v), endofmonth(v), endofyear(v) | sort by id asc;
SET function_date_trunc_return_type_behavior = 0;
SET to_start_of_interval_preserves_argument_type = 1;
-- the next period is past the range of the argument type
t_kql_start_end_of_last_date | project endofmonth(d);
t_kql_start_end_of_last_datetime | project endofmonth(dt), endofyear(dt);
-- the period is past the range of `Date`
print endofmonth(datetime(2200-01-13)); -- { serverError ILLEGAL_DIVISION }
-- constant period expressions stay constant for range bounds
range d from todatetime(startofmonth(datetime(2024-01-13))) to datetime(2024-01-03) step 1d | count;
range n from 1 to 3 step 1 | take getmonth(startofmonth(datetime(2024-01-13)));
range n from 1 to 3 step 1 | take getmonth(startofmonth(startofmonth(datetime(2024-01-13))));
range n from 1 to 3 step 1 | top getmonth(startofmonth(startofmonth(datetime(2024-01-13)))) by n asc;
range n from 1 to 3 step 1 | take getmonth(startofmonth(startofmonth(startofmonth(datetime(2024-01-13)))));
range n from 1 to 3 step 1 | top getmonth(startofmonth(startofmonth(startofmonth(datetime(2024-01-13))))) by n asc;
-- constant arguments keep the default result names of the lambda translation
print dt = datetime(2024-06-13) | summarize startofmonth(datetime(2024-06-13)), startofyear(datetime(2024-06-13));
print dt = datetime(2024-06-13) | summarize startofmonth(datetime(2024-06-13)) | project toStartOfMonth_;
SET enable_extended_results_for_datetime_functions = 1;
print startofweek(datetime(2024-06-15)), startofmonth(datetime(2024-06-15)), endofyear(datetime(2024-06-15));

SET dialect = 'clickhouse';

DROP TABLE t_kql_start_end_of_far;
DROP TABLE t_kql_start_end_of_far_dynamic;
DROP TABLE t_kql_start_end_of_last_date;
DROP TABLE t_kql_start_end_of_last_datetime;
