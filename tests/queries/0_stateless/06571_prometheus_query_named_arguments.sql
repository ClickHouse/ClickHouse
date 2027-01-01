-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- The arguments of `prometheusQuery` can be given by name, `lookback_delta` sets the lookback period,
-- and `prometheusQueryRange` is an alias of `prometheusQuery`.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts_named_args;
CREATE TABLE ts_named_args ENGINE = TimeSeries;

INSERT INTO ts_named_args (metric_name, tags, samples) VALUES
    ('up', map('job', 'a'), [(toDateTime64(100, 3), 1.), (toDateTime64(400, 3), 2.)]);

SELECT '-- the table, the query and the database given by name';
SELECT toUnixTimestamp64Milli(timestamp), value FROM prometheusQuery(table = 'ts_named_args', query = 'up', time = 410);
SELECT toUnixTimestamp64Milli(timestamp), value FROM prometheusQuery(time = 410, query = 'up', database = currentDatabase(), table = 'ts_named_args');

SELECT '-- lookback_delta';
SELECT count() FROM prometheusQuery(ts_named_args, 'up', time = 800);
SELECT toUnixTimestamp64Milli(timestamp), value FROM prometheusQuery(ts_named_args, 'up', time = 800, lookback_delta = 500);
SELECT toUnixTimestamp64Milli(timestamp), value FROM prometheusQuery(ts_named_args, 'up', lookback_delta = INTERVAL 10 MINUTE, time = 800);
SELECT arrayMap(sample -> (toUnixTimestamp64Milli(sample.1), sample.2), samples) FROM prometheusQuery(ts_named_args, 'up', start_time = 100, end_time = 800, step = 350, lookback_delta = 30);

SELECT '-- the alias prometheusQueryRange';
SELECT arrayMap(sample -> (toUnixTimestamp64Milli(sample.1), sample.2), samples) FROM prometheusQueryRange(ts_named_args, 'up', start_time = 100, end_time = 400, step = 150);

SELECT '-- wrong arguments';
SELECT * FROM prometheusQuery(ts_named_args); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT * FROM prometheusQuery(query = 'up', time = 410); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT * FROM prometheusQuery(ts_named_args, 'up'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT * FROM prometheusQuery(ts_named_args, 'up', unknown = 1); -- { serverError BAD_ARGUMENTS }
SELECT * FROM prometheusQuery(ts_named_args, 'up', time = 410, time = 411); -- { serverError BAD_ARGUMENTS }
SELECT * FROM prometheusQuery(ts_named_args, 'up', query = 'up'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM prometheusQuery(ts_named_args, 'up', time = 410, start_time = 100, end_time = 400, step = 150); -- { serverError BAD_ARGUMENTS }
SELECT * FROM prometheusQuery(ts_named_args, 'up', start_time = 100, step = 150); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT * FROM prometheusQuery(ts_named_args, 'up', time = 410, lookback_delta = 0); -- { serverError BAD_ARGUMENTS }

DROP TABLE ts_named_args;
