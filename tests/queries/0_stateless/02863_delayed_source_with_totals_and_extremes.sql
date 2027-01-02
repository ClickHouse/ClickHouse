-- Tags: no-parallel, no-fasttest
-- Tag no-parallel: failpoint is used which can force DelayedSource on other tests

-- Disable aggregation-in-order limit push-down: early termination reduces
-- rows_before_limit_at_least which this test checks for exact value.
SET optimize_aggregation_in_order_limit = 0;

DROP TABLE IF EXISTS 02863_delayed_source;

CREATE TABLE 02863_delayed_source(a Int64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/02863_delayed_source/{replica}', 'r1') ORDER BY a;
INSERT INTO 02863_delayed_source VALUES (1), (2);

SYSTEM ENABLE FAILPOINT use_delayed_remote_source;

SELECT sum(a) FROM remote('127.0.0.4', currentDatabase(), '02863_delayed_source') WITH TOTALS SETTINGS extremes = 1;
SELECT max(explain like '%Delayed%') FROM (EXPLAIN PIPELINE graph=1 SELECT sum(a) FROM remote('127.0.0.4', currentDatabase(), '02863_delayed_source') WITH TOTALS SETTINGS extremes = 1);
SELECT sum(a) FROM remote('127.0.0.4', currentDatabase(), '02863_delayed_source') GROUP BY a ORDER BY a LIMIT 1 FORMAT JSON settings output_format_write_statistics=0;
SELECT sum(number) FROM (SELECT number FROM remote('127.0.0.4', numbers(100)) SETTINGS max_rows_to_read = 0) SETTINGS max_rows_to_read = 50; -- { serverError TOO_MANY_ROWS }
SELECT sum(number) FROM remote('127.0.0.4', numbers(2)) WITH TOTALS SETTINGS max_rows_to_read = 2, extremes = 1;

SYSTEM DISABLE FAILPOINT use_delayed_remote_source;

DROP TABLE 02863_delayed_source;