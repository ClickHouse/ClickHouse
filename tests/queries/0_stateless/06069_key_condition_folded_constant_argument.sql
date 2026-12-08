-- Random settings limits: merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability=(0, 0)
-- The `PartsSplitter` injection filters the rows it reads by the key, which a table attached in another time zone below computes differently than its parts.

-- A filter that spells a key expression with a constant-folded argument uses the key.

DROP TABLE IF EXISTS t_key;
DROP TABLE IF EXISTS t_key_implicit;
DROP TABLE IF EXISTS t_key_date;
DROP TABLE IF EXISTS t_key_hash;
DROP TABLE IF EXISTS t_key_skip;
DROP TABLE IF EXISTS t_key_partition;
DROP TABLE IF EXISTS t_key_bool;
DROP TABLE IF EXISTS t_key_zero;
DROP TABLE IF EXISTS t_key_tz;
DROP TABLE IF EXISTS t_key_format;
DROP TABLE IF EXISTS t_key_format_skip;
DROP TABLE IF EXISTS t_key_session_tz;
DROP TABLE IF EXISTS t_key_attach;
DROP TABLE IF EXISTS t_key_attach_string;
DROP TABLE IF EXISTS t_key_attach_text;

CREATE TABLE t_key (a DateTime('UTC')) ENGINE = MergeTree ORDER BY toStartOfInterval(a, toIntervalSecond(12)) SETTINGS index_granularity = 64;
INSERT INTO t_key SELECT toDateTime('2020-01-01 00:00:00', 'UTC') + number FROM numbers(20000);

SELECT count() FROM t_key WHERE toStartOfInterval(a, toIntervalSecond(12)) = toDateTime('2020-01-01 00:10:00', 'UTC') SETTINGS force_primary_key = 1, max_rows_to_read = 1000;
SELECT count() FROM t_key WHERE toStartOfInterval(a, INTERVAL 12 SECOND) = toDateTime('2020-01-01 00:10:00', 'UTC') SETTINGS force_primary_key = 1, max_rows_to_read = 1000;
SELECT count() FROM t_key WHERE toStartOfInterval(a, toIntervalSecond(12)) IN (toDateTime('2020-01-01 00:10:00', 'UTC'), toDateTime('2020-01-01 00:20:00', 'UTC')) SETTINGS force_primary_key = 1, max_rows_to_read = 1000;
SELECT count() FROM t_key WHERE toStartOfInterval(a, toIntervalSecond(12)) >= toDateTime('2020-01-01 00:10:00', 'UTC') AND toStartOfInterval(a, toIntervalSecond(12)) < toDateTime('2020-01-01 00:11:00', 'UTC') SETTINGS force_primary_key = 1, max_rows_to_read = 1000;

-- Another interval unit spells its constant the same way, but it is another expression.
SELECT count(), (SELECT countIf(toStartOfInterval(a, toIntervalMinute(12)) = toDateTime('2020-01-01 00:12:00', 'UTC')) FROM t_key) FROM t_key WHERE toStartOfInterval(a, toIntervalMinute(12)) = toDateTime('2020-01-01 00:12:00', 'UTC');
SELECT count(), (SELECT countIf(toStartOfInterval(a, toIntervalMinute(12)) IN (toDateTime('2020-01-01 00:12:00', 'UTC'), toDateTime('2020-01-01 00:24:00', 'UTC'))) FROM t_key) FROM t_key WHERE toStartOfInterval(a, toIntervalMinute(12)) IN (toDateTime('2020-01-01 00:12:00', 'UTC'), toDateTime('2020-01-01 00:24:00', 'UTC'));

-- The table of the issue: a column without a time zone.
CREATE TABLE t_key_implicit (a DateTime) ENGINE = MergeTree ORDER BY toStartOfInterval(a, toIntervalSecond(12)) SETTINGS index_granularity = 64;
INSERT INTO t_key_implicit SELECT toDateTime('2020-01-01 00:00:00') + number FROM numbers(20000);
SELECT count() FROM t_key_implicit WHERE toStartOfInterval(a, toIntervalSecond(12)) = toDateTime('2020-01-01 00:10:00') SETTINGS force_primary_key = 1, max_rows_to_read = 1000;

-- The key is a monotonic or a deterministic function of the expression.
CREATE TABLE t_key_date (a DateTime('UTC')) ENGINE = MergeTree ORDER BY toDate(toStartOfInterval(a, toIntervalSecond(12))) SETTINGS index_granularity = 64;
INSERT INTO t_key_date SELECT toDateTime('2020-01-01 00:00:00', 'UTC') + number FROM numbers(20000);
SELECT count() FROM t_key_date WHERE toStartOfInterval(a, toIntervalSecond(12)) = toDateTime('2020-01-01 00:10:00', 'UTC') SETTINGS force_primary_key = 1;

CREATE TABLE t_key_hash (a DateTime('UTC')) ENGINE = MergeTree ORDER BY cityHash64(toStartOfInterval(a, toIntervalSecond(12))) SETTINGS index_granularity = 64;
INSERT INTO t_key_hash SELECT toDateTime('2020-01-01 00:00:00', 'UTC') + number FROM numbers(20000);
SELECT count() FROM t_key_hash WHERE toStartOfInterval(a, toIntervalSecond(12)) = toDateTime('2020-01-01 00:10:00', 'UTC') SETTINGS force_primary_key = 1, max_rows_to_read = 1000;

-- A `minmax` skip index, a partition key and a bare boolean key on the expression.
CREATE TABLE t_key_skip (a DateTime('UTC'), b DateTime('UTC'), INDEX i toStartOfInterval(b, toIntervalSecond(12)) TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 64;
INSERT INTO t_key_skip SELECT toDateTime('2020-01-01 00:00:00', 'UTC') + number, toDateTime('2020-01-01 00:00:00', 'UTC') + number FROM numbers(20000);
SELECT count() FROM t_key_skip WHERE toStartOfInterval(b, toIntervalSecond(12)) = toDateTime('2020-01-01 00:10:00', 'UTC') SETTINGS force_data_skipping_indices = 'i', max_rows_to_read = 1000;

CREATE TABLE t_key_partition (a DateTime('UTC')) ENGINE = MergeTree PARTITION BY cityHash64(toStartOfInterval(a, toIntervalSecond(12))) % 2 ORDER BY tuple();
INSERT INTO t_key_partition SELECT toDateTime('2020-01-01 00:00:00', 'UTC') + number FROM numbers(20000);
SELECT count() FROM t_key_partition WHERE toStartOfInterval(a, toIntervalSecond(12)) = toDateTime('2020-01-01 00:10:00', 'UTC') SETTINGS max_rows_to_read = 15136;

CREATE TABLE t_key_bool (a DateTime('UTC')) ENGINE = MergeTree ORDER BY toStartOfInterval(a, toIntervalSecond(12)) > toDateTime('2020-01-01 00:10:00', 'UTC') SETTINGS index_granularity = 64;
INSERT INTO t_key_bool SELECT toDateTime('2020-01-01 00:00:00', 'UTC') + number FROM numbers(20000);
SELECT count() FROM t_key_bool WHERE toStartOfInterval(a, toIntervalSecond(12)) > toDateTime('2020-01-01 00:10:00', 'UTC') SETTINGS force_primary_key = 1, max_rows_to_read = 19500;

-- Constants that compare equal by value but differ in sign of zero or in time zone are other expressions.
CREATE TABLE t_key_zero (a Float64) ENGINE = MergeTree ORDER BY a / 0. SETTINGS index_granularity = 1;
INSERT INTO t_key_zero VALUES (-1), (1);
SELECT count(), (SELECT countIf(a / -0. = inf) FROM t_key_zero) FROM t_key_zero WHERE a / -0. = inf;
SELECT a FROM t_key_zero ORDER BY a / -0. LIMIT 1 SETTINGS optimize_read_in_order = 1;

CREATE TABLE t_key_tz (a DateTime('UTC')) ENGINE = MergeTree ORDER BY dateDiff('day', toDateTime('2020-01-01 20:00:00', 'UTC'), a) SETTINGS index_granularity = 1;
INSERT INTO t_key_tz SELECT toDateTime('2020-01-01 00:00:00', 'UTC') + number * 3600 FROM numbers(96);
SELECT count(), (SELECT countIf(dateDiff('day', toDateTime('2020-01-02 05:00:00', 'Asia/Tokyo'), a) = 1) FROM t_key_tz) FROM t_key_tz WHERE dateDiff('day', toDateTime('2020-01-02 05:00:00', 'Asia/Tokyo'), a) = 1;
SELECT count() FROM t_key_tz WHERE dateDiff('day', toDateTime('2020-01-01 20:00:00', 'UTC'), a) = 1 SETTINGS force_primary_key = 1, max_rows_to_read = 48;

-- `formatRowNoNewline` writes the names of its arguments into its result, so it is another expression for another argument name.
-- Parallel replicas compute it without the alias.
CREATE TABLE t_key_format (x UInt64) ENGINE = MergeTree ORDER BY formatRowNoNewline('JSONEachRow', x + toUInt64(2)) SETTINGS index_granularity = 1;
INSERT INTO t_key_format SELECT number FROM numbers(10);
SELECT count(), (SELECT countIf(formatRowNoNewline('JSONEachRow', (x + toUInt64(2)) AS y) = '{"y":2}') FROM t_key_format) FROM t_key_format WHERE formatRowNoNewline('JSONEachRow', (x + toUInt64(2)) AS y) = '{"y":2}' SETTINGS enable_parallel_replicas = 0;

CREATE TABLE t_key_format_skip (k UInt64, x UInt64, INDEX i formatRowNoNewline('JSONEachRow', x + toUInt64(2)) TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_key_format_skip SELECT number, number FROM numbers(10);
SELECT count(), (SELECT countIf(formatRowNoNewline('JSONEachRow', (x + toUInt64(2)) AS y) = '{"y":2}') FROM t_key_format_skip) FROM t_key_format_skip WHERE formatRowNoNewline('JSONEachRow', (x + toUInt64(2)) AS y) = '{"y":2}' SETTINGS enable_parallel_replicas = 0;

-- A `DateTime` without a time zone takes the session one: the key constant has UTC, the filter constant Asia/Tokyo.
SET session_timezone = 'UTC';
CREATE TABLE t_key_session_tz (a DateTime('UTC')) ENGINE = MergeTree ORDER BY dateDiff('day', toDateTime('2020-01-01 20:00:00'), a) SETTINGS index_granularity = 1;
INSERT INTO t_key_session_tz SELECT toDateTime('2020-01-01 00:00:00', 'UTC') + number * 3600 FROM numbers(96);
SET session_timezone = 'Asia/Tokyo';
SELECT count(), (SELECT countIf(dateDiff('day', toDateTime('2020-01-02 05:00:00'), a) = 1) FROM t_key_session_tz) FROM t_key_session_tz WHERE dateDiff('day', toDateTime('2020-01-02 05:00:00'), a) = 1;
SET session_timezone = 'UTC';

-- A key constant or conversion without a time zone, or a function of a text column, is computed again in the time zone of the session that attaches the table; the parts hold the UTC values.
SET session_timezone = 'UTC';
CREATE TABLE t_key_attach (a DateTime('UTC')) ENGINE = MergeTree ORDER BY a - toDateTime('2020-01-01 05:00:00') SETTINGS index_granularity = 1;
INSERT INTO t_key_attach SELECT toDateTime('2020-01-01 00:00:00', 'UTC') + number * 3600 FROM numbers(96);
CREATE TABLE t_key_attach_string (s String) ENGINE = MergeTree ORDER BY toStartOfInterval(toDateTime(s), toIntervalSecond(12)) SETTINGS index_granularity = 1;
INSERT INTO t_key_attach_string SELECT toString(toDateTime('2020-01-01 00:00:00', 'UTC') + number * 3600) FROM numbers(96);
CREATE TABLE t_key_attach_text (s String) ENGINE = MergeTree ORDER BY intDiv(toUnixTimestamp(s), toUInt32(toIntervalSecond(12))) SETTINGS index_granularity = 1;
INSERT INTO t_key_attach_text SELECT toString(toDateTime('2020-01-01 00:00:00', 'UTC') + number * 3600) FROM numbers(96);
DETACH TABLE t_key_attach;
DETACH TABLE t_key_attach_string;
DETACH TABLE t_key_attach_text;
SET session_timezone = 'Asia/Tokyo';
ATTACH TABLE t_key_attach;
ATTACH TABLE t_key_attach_string;
ATTACH TABLE t_key_attach_text;
SELECT count(), (SELECT countIf(a - toDateTime('2020-01-01 05:00:00') = 3600 * 28) FROM t_key_attach) FROM t_key_attach WHERE a - toDateTime('2020-01-01 05:00:00') = 3600 * 28;
SELECT count(), (SELECT countIf(toStartOfInterval(toDateTime(s), toIntervalSecond(12)) = toDateTime('2020-01-02 05:00:00')) FROM t_key_attach_string) FROM t_key_attach_string WHERE toStartOfInterval(toDateTime(s), toIntervalSecond(12)) = toDateTime('2020-01-02 05:00:00');
SELECT count(), (SELECT countIf(intDiv(toUnixTimestamp(s), toUInt32(toIntervalSecond(12))) = intDiv(toUnixTimestamp('2020-01-02 05:00:00'), toUInt32(toIntervalSecond(12)))) FROM t_key_attach_text) FROM t_key_attach_text WHERE intDiv(toUnixTimestamp(s), toUInt32(toIntervalSecond(12))) = intDiv(toUnixTimestamp('2020-01-02 05:00:00'), toUInt32(toIntervalSecond(12)));
SET session_timezone = 'UTC';

DROP TABLE t_key;
DROP TABLE t_key_implicit;
DROP TABLE t_key_date;
DROP TABLE t_key_hash;
DROP TABLE t_key_skip;
DROP TABLE t_key_partition;
DROP TABLE t_key_bool;
DROP TABLE t_key_zero;
DROP TABLE t_key_tz;
DROP TABLE t_key_format;
DROP TABLE t_key_format_skip;
DROP TABLE t_key_session_tz;
DROP TABLE t_key_attach;
DROP TABLE t_key_attach_string;
DROP TABLE t_key_attach_text;
