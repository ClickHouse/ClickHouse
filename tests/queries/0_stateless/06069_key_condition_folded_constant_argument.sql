-- A filter that spells a key expression with a constant-folded argument uses the key.

DROP TABLE IF EXISTS t_key;
DROP TABLE IF EXISTS t_key_date;
DROP TABLE IF EXISTS t_key_hash;

CREATE TABLE t_key (a DateTime('UTC')) ENGINE = MergeTree ORDER BY toStartOfInterval(a, toIntervalSecond(12)) SETTINGS index_granularity = 64;
INSERT INTO t_key SELECT toDateTime('2020-01-01 00:00:00', 'UTC') + number FROM numbers(20000);

SELECT count() FROM t_key WHERE toStartOfInterval(a, toIntervalSecond(12)) = toDateTime('2020-01-01 00:10:00', 'UTC') SETTINGS force_primary_key = 1;
SELECT count() FROM t_key WHERE toStartOfInterval(a, INTERVAL 12 SECOND) = toDateTime('2020-01-01 00:10:00', 'UTC') SETTINGS force_primary_key = 1;
SELECT count() FROM t_key WHERE toStartOfInterval(a, toIntervalSecond(12)) IN (toDateTime('2020-01-01 00:10:00', 'UTC'), toDateTime('2020-01-01 00:20:00', 'UTC')) SETTINGS force_primary_key = 1;
SELECT count() FROM t_key WHERE toStartOfInterval(a, toIntervalSecond(12)) >= toDateTime('2020-01-01 00:10:00', 'UTC') AND toStartOfInterval(a, toIntervalSecond(12)) < toDateTime('2020-01-01 00:11:00', 'UTC') SETTINGS force_primary_key = 1;

-- Another interval unit spells its constant the same way, but it is another expression.
SELECT count(), (SELECT countIf(toStartOfInterval(a, toIntervalMinute(12)) = toDateTime('2020-01-01 00:12:00', 'UTC')) FROM t_key) FROM t_key WHERE toStartOfInterval(a, toIntervalMinute(12)) = toDateTime('2020-01-01 00:12:00', 'UTC');
SELECT count(), (SELECT countIf(toStartOfInterval(a, toIntervalMinute(12)) IN (toDateTime('2020-01-01 00:12:00', 'UTC'), toDateTime('2020-01-01 00:24:00', 'UTC'))) FROM t_key) FROM t_key WHERE toStartOfInterval(a, toIntervalMinute(12)) IN (toDateTime('2020-01-01 00:12:00', 'UTC'), toDateTime('2020-01-01 00:24:00', 'UTC'));

-- The key is a monotonic or a deterministic function of the expression.
CREATE TABLE t_key_date (a DateTime('UTC')) ENGINE = MergeTree ORDER BY toDate(toStartOfInterval(a, toIntervalSecond(12))) SETTINGS index_granularity = 64;
INSERT INTO t_key_date SELECT toDateTime('2020-01-01 00:00:00', 'UTC') + number FROM numbers(20000);
SELECT count() FROM t_key_date WHERE toStartOfInterval(a, toIntervalSecond(12)) = toDateTime('2020-01-01 00:10:00', 'UTC') SETTINGS force_primary_key = 1;

CREATE TABLE t_key_hash (a DateTime('UTC')) ENGINE = MergeTree ORDER BY cityHash64(toStartOfInterval(a, toIntervalSecond(12))) SETTINGS index_granularity = 64;
INSERT INTO t_key_hash SELECT toDateTime('2020-01-01 00:00:00', 'UTC') + number FROM numbers(20000);
SELECT count() FROM t_key_hash WHERE toStartOfInterval(a, toIntervalSecond(12)) = toDateTime('2020-01-01 00:10:00', 'UTC') SETTINGS force_primary_key = 1;

DROP TABLE t_key;
DROP TABLE t_key_date;
DROP TABLE t_key_hash;
