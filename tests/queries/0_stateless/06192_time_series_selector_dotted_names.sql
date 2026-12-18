-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

SET allow_experimental_time_series_table = 1;

-- A dotted database name in the two-string form is taken as the database as a whole.
DROP DATABASE IF EXISTS `metrics.prod`;
CREATE DATABASE `metrics.prod`;
CREATE TABLE `metrics.prod`.`ts` ENGINE = TimeSeries;
INSERT INTO `metrics.prod`.`ts` (metric_name, tags, samples) VALUES ('m', map(), [(toDateTime64(1, 3), 22.)]);
SELECT 'dotted_db', sum(arraySum(x -> x.2, samples)) FROM timeSeriesSelector('metrics.prod', 'ts', 'm', min_time = 0, max_time = 10, return_columns = 'samples');

-- With an explicit database, a dotted table name is kept whole instead of being split at the dot.
CREATE TABLE `metrics.prod`.`metrics.ts` ENGINE = TimeSeries;
INSERT INTO `metrics.prod`.`metrics.ts` (metric_name, tags, samples) VALUES ('m', map(), [(toDateTime64(1, 3), 33.)]);
SELECT 'dotted_table', sum(arraySum(x -> x.2, samples)) FROM timeSeriesSelector('metrics.prod', 'metrics.ts', 'm', min_time = 0, max_time = 10, return_columns = 'samples');

-- The table and the selector may be computed expressions, not only string literals.
SELECT 'computed_selector', sum(arraySum(x -> x.2, samples)) FROM timeSeriesSelector('metrics.prod', 'ts', concat('m', ''), min_time = 0, max_time = 10, return_columns = 'samples');
SELECT 'computed_table', sum(arraySum(x -> x.2, samples)) FROM timeSeriesSelector('metrics.prod', concat('t', 's'), 'm', min_time = 0, max_time = 10, return_columns = 'samples');

DROP DATABASE `metrics.prod`;