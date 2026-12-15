-- Random settings limits: merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability=(0, 0)
-- The `PartsSplitter` injection filters the rows it reads by the key, which a table attached in another time zone below computes differently than its parts.

-- A filter that spells a key expression with an interval constant uses the key.

DROP TABLE IF EXISTS t_key;
DROP TABLE IF EXISTS t_key_implicit;
DROP TABLE IF EXISTS t_key_skip;
DROP TABLE IF EXISTS t_key_folded_interval;
DROP TABLE IF EXISTS t_key_attach;
DROP TABLE IF EXISTS t_key_attach_skip;
DROP TABLE IF EXISTS t_key_setting;

CREATE TABLE t_key (a DateTime('UTC')) ENGINE = MergeTree ORDER BY toStartOfInterval(a, toIntervalSecond(12)) SETTINGS index_granularity = 64;
INSERT INTO t_key SELECT toDateTime('2020-01-01 00:00:00', 'UTC') + number FROM numbers(20000);

SELECT count() FROM t_key WHERE toStartOfInterval(a, toIntervalSecond(12)) = toDateTime('2020-01-01 00:10:00', 'UTC') SETTINGS force_primary_key = 1, max_rows_to_read = 1000;
SELECT count() FROM t_key WHERE toStartOfInterval(a, INTERVAL 12 SECOND) = toDateTime('2020-01-01 00:10:00', 'UTC') SETTINGS force_primary_key = 1, max_rows_to_read = 1000;
SELECT count() FROM t_key WHERE toStartOfInterval(a, toIntervalSecond(12)) IN (toDateTime('2020-01-01 00:10:00', 'UTC'), toDateTime('2020-01-01 00:20:00', 'UTC')) SETTINGS force_primary_key = 1, max_rows_to_read = 1000;
SELECT count() FROM t_key WHERE toStartOfInterval(a, toIntervalSecond(12)) >= toDateTime('2020-01-01 00:10:00', 'UTC') AND toStartOfInterval(a, toIntervalSecond(12)) < toDateTime('2020-01-01 00:11:00', 'UTC') SETTINGS force_primary_key = 1, max_rows_to_read = 1000;

-- Another interval unit with the same number is another expression.
SELECT count(), (SELECT countIf(toStartOfInterval(a, toIntervalMinute(12)) = toDateTime('2020-01-01 00:12:00', 'UTC')) FROM t_key) FROM t_key WHERE toStartOfInterval(a, toIntervalMinute(12)) = toDateTime('2020-01-01 00:12:00', 'UTC');

-- The table of the issue: a column without a time zone.
CREATE TABLE t_key_implicit (a DateTime) ENGINE = MergeTree ORDER BY toStartOfInterval(a, toIntervalSecond(12)) SETTINGS index_granularity = 64;
INSERT INTO t_key_implicit SELECT toDateTime('2020-01-01 00:00:00') + number FROM numbers(20000);
SELECT count() FROM t_key_implicit WHERE toStartOfInterval(a, toIntervalSecond(12)) = toDateTime('2020-01-01 00:10:00') SETTINGS force_primary_key = 1, max_rows_to_read = 1000;

-- A `minmax` skip index on the expression.
CREATE TABLE t_key_skip (a DateTime('UTC'), b DateTime('UTC'), INDEX i toStartOfInterval(b, toIntervalSecond(12)) TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 64;
INSERT INTO t_key_skip SELECT toDateTime('2020-01-01 00:00:00', 'UTC') + number, toDateTime('2020-01-01 00:00:00', 'UTC') + number FROM numbers(20000);
SELECT count() FROM t_key_skip WHERE toStartOfInterval(b, toIntervalSecond(12)) = toDateTime('2020-01-01 00:10:00', 'UTC') SETTINGS force_data_skipping_indices = 'i', max_rows_to_read = 1000;

-- An interval that the key computes from an expression is not matched.
CREATE TABLE t_key_folded_interval (a DateTime('UTC')) ENGINE = MergeTree ORDER BY toStartOfInterval(a, toIntervalSecond(6 + 6)) SETTINGS index_granularity = 64;
INSERT INTO t_key_folded_interval SELECT toDateTime('2020-01-01 00:00:00', 'UTC') + number FROM numbers(20000);
SELECT count(), (SELECT countIf(toStartOfInterval(a, toIntervalSecond(6 + 6)) = toDateTime('2020-01-01 00:10:00', 'UTC')) FROM t_key_folded_interval) FROM t_key_folded_interval WHERE toStartOfInterval(a, toIntervalSecond(6 + 6)) = toDateTime('2020-01-01 00:10:00', 'UTC');

-- A constant the key folded in the time zone of the session that attached it, and a function that captured another setting, are not matched.
SET session_timezone = 'UTC';
CREATE TABLE t_key_attach (a UInt64) ENGINE = MergeTree ORDER BY a + toUnixTimestamp('2020-01-01 05:00:00') SETTINGS index_granularity = 1;
CREATE TABLE t_key_attach_skip (a UInt64, INDEX i a + toUnixTimestamp('2020-01-01 05:00:00') TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1;
INSERT INTO t_key_attach SELECT number FROM numbers(30);
INSERT INTO t_key_attach_skip SELECT number FROM numbers(30);
DETACH TABLE t_key_attach;
DETACH TABLE t_key_attach_skip;
SET session_timezone = 'Asia/Tokyo';
ATTACH TABLE t_key_attach;
ATTACH TABLE t_key_attach_skip;
SELECT count(), (SELECT countIf(a + toUnixTimestamp('2020-01-01 05:00:00') = toUnixTimestamp('2020-01-01 05:00:00') + 28) FROM t_key_attach) FROM t_key_attach WHERE a + toUnixTimestamp('2020-01-01 05:00:00') = toUnixTimestamp('2020-01-01 05:00:00') + 28;
SELECT count(), (SELECT countIf(a + toUnixTimestamp('2020-01-01 05:00:00') = toUnixTimestamp('2020-01-01 05:00:00') + 28) FROM t_key_attach_skip) FROM t_key_attach_skip WHERE a + toUnixTimestamp('2020-01-01 05:00:00') = toUnixTimestamp('2020-01-01 05:00:00') + 28;
SET session_timezone = 'UTC';

SET formatdatetime_parsedatetime_m_is_month_name = 1;
CREATE TABLE t_key_setting (a DateTime('UTC')) ENGINE = MergeTree ORDER BY formatDateTime(a, concat('%', 'M')) SETTINGS index_granularity = 1;
INSERT INTO t_key_setting VALUES ('2020-01-01 00:00:00'), ('2020-01-01 00:01:00');
SET formatdatetime_parsedatetime_m_is_month_name = 0;
SELECT count(), (SELECT countIf(formatDateTime(a, '%M') = '00') FROM t_key_setting) FROM t_key_setting WHERE formatDateTime(a, '%M') = '00';

DROP TABLE t_key;
DROP TABLE t_key_implicit;
DROP TABLE t_key_skip;
DROP TABLE t_key_folded_interval;
DROP TABLE t_key_attach;
DROP TABLE t_key_attach_skip;
DROP TABLE t_key_setting;
