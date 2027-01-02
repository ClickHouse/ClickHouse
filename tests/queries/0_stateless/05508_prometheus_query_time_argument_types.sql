-- Tags: no-fasttest
-- ^^ ANTLR4 support is disabled in the fast-test build, and the PromQL grammar requires it.

-- The time arguments of `prometheusQuery`, `prometheusQueryRange` and `timeSeriesSelector` are constant expressions,
-- read by their exact data type: integers, floats, `DateTime`, `DateTime64`, `Interval` (a duration), strings, also
-- under `Nullable` or `LowCardinality`. `Bool` (a literal or an expression) is not a time and NULL has no value, so
-- both are rejected.

SET allow_experimental_time_series_table = 1;

DROP TABLE IF EXISTS ts_time_arguments;
CREATE TABLE ts_time_arguments (samples Array(Tuple(DateTime64(3, 'UTC'), Float64))) ENGINE = TimeSeries;

SELECT '-- timestamps';
SELECT timestamp, value FROM prometheusQuery('ts_time_arguments', '7', time = 1000);
SELECT timestamp, value FROM prometheusQuery('ts_time_arguments', '7', time = toInt32(1000));
SELECT timestamp, value FROM prometheusQuery('ts_time_arguments', '7', time = toFloat32(1000.5));
SELECT timestamp, value FROM prometheusQuery('ts_time_arguments', '7', time = 1000.25);
SELECT timestamp, value FROM prometheusQuery('ts_time_arguments', '7', time = toDateTime('2024-01-01 00:00:00', 'UTC'));
SELECT timestamp, value FROM prometheusQuery('ts_time_arguments', '7', time = toDateTime64('2024-01-01 00:00:00.123', 3, 'UTC'));
SELECT timestamp, value FROM prometheusQuery('ts_time_arguments', '7', time = toDecimal64(1000.5, 1));
SELECT timestamp, value FROM prometheusQuery('ts_time_arguments', '7', time = '2024-01-01T00:00:00.5Z');
SELECT timestamp, value FROM prometheusQuery('ts_time_arguments', '7', time = toNullable(1000));
SELECT timestamp, value FROM prometheusQuery('ts_time_arguments', '7', time = toLowCardinality('1000'));
SELECT timestamp, value FROM prometheusQuery('ts_time_arguments', '7', time = toFixedString('1000', 4));
-- `Variant` and `Dynamic` hold the value of their active alternative.
SELECT timestamp, value FROM prometheusQuery('ts_time_arguments', '7', time = CAST(toUInt64(1000) AS Variant(UInt64, String)));
SELECT timestamp, value FROM prometheusQuery('ts_time_arguments', '7', time = CAST('2024-01-01T00:00:00Z' AS Variant(UInt64, String)));
SELECT timestamp, value FROM prometheusQuery('ts_time_arguments', '7', time = CAST(1000 AS Dynamic));
-- A comparison is a `UInt8`, not a `Bool`.
SELECT timestamp, value FROM prometheusQuery('ts_time_arguments', '7', time = (1 = 1));

SELECT '-- durations';
SELECT * FROM prometheusQuery('ts_time_arguments', '7', start_time = 1000, end_time = 1060, step = INTERVAL 30 SECOND);
SELECT * FROM prometheusQuery('ts_time_arguments', '7', start_time = 1000, end_time = 1001, step = INTERVAL 500 MILLISECOND);
SELECT * FROM prometheusQuery('ts_time_arguments', '7', start_time = 1000, end_time = 1060, step = '30s');
SELECT * FROM prometheusQuery('ts_time_arguments', '7', start_time = 1000, end_time = 1060, step = toFloat64(30));
SELECT * FROM prometheusQuery('ts_time_arguments', '7', start_time = CAST(1000 AS Dynamic), end_time = 1060, step = CAST(toFloat64(30) AS Dynamic));

SELECT '-- timeSeriesSelector';
SELECT count() FROM timeSeriesSelector('ts_time_arguments', 'up', min_time = toDateTime64('2024-01-01 00:00:00', 3, 'UTC'), max_time = toDateTime64('2024-01-02 00:00:00', 3, 'UTC'), return_columns = 'id_samples');
SELECT count() FROM timeSeriesSelector('ts_time_arguments', 'up', min_time = 1000, max_time = toFloat32(2000), return_columns = 'id_samples');

SELECT '-- rejected';
SELECT timestamp FROM prometheusQuery('ts_time_arguments', '7', time = true); -- { serverError BAD_ARGUMENTS }
SELECT timestamp FROM prometheusQuery('ts_time_arguments', '7', time = toBool(1)); -- { serverError BAD_ARGUMENTS }
SELECT timestamp FROM prometheusQuery('ts_time_arguments', '7', time = CAST(true AS Variant(Bool, String))); -- { serverError BAD_ARGUMENTS }
SELECT timestamp FROM prometheusQuery('ts_time_arguments', '7', time = CAST(NULL AS Dynamic)); -- { serverError BAD_ARGUMENTS }
SELECT timestamp FROM prometheusQuery('ts_time_arguments', '7', time = CAST(NULL AS Nullable(UInt32))); -- { serverError BAD_ARGUMENTS }
SELECT timestamp FROM prometheusQuery('ts_time_arguments', '7', time = nan); -- { serverError BAD_ARGUMENTS }
SELECT timestamp FROM prometheusQuery('ts_time_arguments', '7', time = toUUID('00000000-0000-0000-0000-000000000000')); -- { serverError BAD_ARGUMENTS }
SELECT timestamp FROM prometheusQuery('ts_time_arguments', '7', start_time = 1000, end_time = 1060, step = true); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM timeSeriesSelector('ts_time_arguments', 'up', min_time = 1000, max_time = false, return_columns = 'id_samples'); -- { serverError BAD_ARGUMENTS }

DROP TABLE ts_time_arguments;
