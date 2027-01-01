-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

SET enable_time_series_table = 1;

DROP TABLE IF EXISTS rx;
CREATE TABLE rx ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;

INSERT INTO rx (metric_name, tags, samples) VALUES
    ('m', {'pod':'gold-1'}, [(1000, 1.)]),
    ('m', {'pod':'app-gold-1'}, [(1000, 2.)]),
    ('m', {'pod':'zzz-1'}, [(1000, 3.)]),
    ('m', {'pod':'zzz'}, [(1000, 4.)]),
    ('m', {'pod':'gold.*'}, [(1000, 5.)]),
    ('m', {'pod':'zzz|1'}, [(1000, 6.)]);

SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'm{pod=~"zzz|gold.*"}', time = 1000) ORDER BY value);
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'm{pod=~"gold.*|zzz"}', time = 1000) ORDER BY value);
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'm{pod=~"^zzz|gold.*$"}', time = 1000) ORDER BY value);
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'm{pod!~"zzz|gold.*"}', time = 1000) ORDER BY value);

SELECT '-- a quote without the end extends to the end of the regex';
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'm{pod=~"zzz|\\\\Qgold.*"}', time = 1000) ORDER BY value);
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'm{pod!~"zzz|\\\\Qgold.*"}', time = 1000) ORDER BY value);
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'm{pod=~"\\\\Qgold.*"}', time = 1000) ORDER BY value);

SELECT '-- alternatives inside a group, a character class or a quote are not wrapped';
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'm{pod=~"(zzz|gold)-1"}', time = 1000) ORDER BY value);
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'm{pod=~"zz[|z]"}', time = 1000) ORDER BY value);
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'm{pod=~"\\\\Qzzz|\\\\E.*"}', time = 1000) ORDER BY value);

SELECT '-- generated regular expressions';

-- A regex of a matcher is passed to `fullMatch` as is: the anchoring happens inside the function,
-- in a way that keeps the leading literal visible to `extractFixedPrefixFromRegularExpression`,
-- so the primary key on `metric_name` can filter by the fixed prefix of the regex.
SELECT count() FROM timeSeriesSelector(rx, '{__name__=~"^(node_foo|node_bar)$"}', min_time = 0, max_time = 2000, return_columns = 'id_timestamp_value') SETTINGS log_comment = 'promql_anchor_1';
SELECT count() FROM timeSeriesSelector(rx, '{__name__=~"m.*"}', min_time = 0, max_time = 2000, return_columns = 'id_timestamp_value') SETTINGS log_comment = 'promql_anchor_2';
SELECT count() FROM timeSeriesSelector(rx, '{__name__=~"zzz|m.*"}', min_time = 0, max_time = 2000, return_columns = 'id_timestamp_value') SETTINGS log_comment = 'promql_anchor_3';
SELECT count() FROM timeSeriesSelector(rx, '{__name__=~"\\\\Qm"}', min_time = 0, max_time = 2000, return_columns = 'id_timestamp_value') SETTINGS log_comment = 'promql_anchor_4';
SELECT count() FROM timeSeriesSelector(rx, '{__name__=~"zzz|\\\\Qm"}', min_time = 0, max_time = 2000, return_columns = 'id_timestamp_value') SETTINGS log_comment = 'promql_anchor_5';

SYSTEM FLUSH LOGS query_log, text_log;
SELECT q.log_comment, extract(t.message, 'fullMatch\\(metric_name, (\'[^\']*\')\\)')
FROM system.text_log AS t
INNER JOIN
(
    SELECT query_id, log_comment FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND startsWith(log_comment, 'promql_anchor_')
) AS q USING (query_id)
WHERE t.event_date >= yesterday() AND t.logger_name = 'StorageTimeSeriesSelector' AND startsWith(t.message, 'Will execute query:')
ORDER BY q.log_comment
SETTINGS max_rows_to_read = 0; -- system.text_log can be really big

DROP TABLE rx;

SELECT '-- the closing bracket of a POSIX named class does not close the enclosing class';
CREATE TABLE rx ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO rx (metric_name, tags, samples) VALUES
    ('m', {'pod':'abc'}, [(1000, 1.)]),
    ('m', {'pod':'app-gold-1'}, [(1000, 2.)]),
    ('m', {'pod':'gold-1'}, [(1000, 3.)]),
    ('m', {'pod':'('}, [(1000, 4.)]),
    ('m', {'pod':'gold\nother'}, [(1000, 5.)]),
    ('m', {'pod':'gold'}, [(1000, 6.)]),
    ('m', {'pod':'a'}, [(1000, 7.)]);
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'm{pod=~"[[:alpha:](]|gold.*"}', time = 1000) ORDER BY value);
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'm{pod!~"[[:alpha:](]|gold.*"}', time = 1000) ORDER BY value);

SELECT '-- an inline multiline flag does not apply to the end anchor';
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'm{pod=~"(?m)gold"}', time = 1000) ORDER BY value);
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'm{pod!~"(?m)gold"}', time = 1000) ORDER BY value);
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'm{pod=~"(?m)gold$"}', time = 1000) ORDER BY value);
DROP TABLE rx;
