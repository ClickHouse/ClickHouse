-- Tags: shard

SET session_timezone = '';
SET prefer_localhost_replica = 1; -- One shard is local, the other one is remote.
SET serialize_query_plan = 0; -- A serialized plan loses the time zones of its types, also without `GLOBAL`.

DROP TABLE IF EXISTS t_left;
DROP TABLE IF EXISTS t_right;

CREATE TABLE t_left (k UInt8) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_right
(
    k UInt8,
    f DateTime,
    a Array(DateTime64(3)),
    s SimpleAggregateFunction(max, DateTime),
    m AggregateFunction(max, DateTime),
    h UInt8
)
ENGINE = MergeTree ORDER BY k;

INSERT INTO t_left VALUES (1);
INSERT INTO t_right SELECT 1, toDateTime(1685577600) AS d, [d], d, initializeAggregation('maxState', d), toHour(d);

-- The columns of the table have the time zone of the server, and `t.2` has `session_timezone`, on both shards.
-- The time zone of the server is random, so at least one of the two `session_timezone` has another hour.
SELECT count(), countIf(toHour(r.f) = r.h), countIf(toHour(r.a[1]) = r.h), countIf(toHour(r.s) = r.h),
    countIf(toHour(finalizeAggregation(r.m)) = r.h), countIf(toHour(r.t.1) = r.h), countIf(toHour(r.t.2) = 9)
FROM remote('127.0.0.{1,2}', currentDatabase(), t_left) AS l
GLOBAL JOIN (SELECT k, f, a, s, m, h, tuple(f, toDateTime(toUInt32(f))) AS t FROM t_right) AS r ON l.k = r.k
SETTINGS session_timezone = 'Asia/Tokyo';

SELECT count(), countIf(toHour(r.f) = r.h), countIf(toHour(r.a[1]) = r.h), countIf(toHour(r.s) = r.h),
    countIf(toHour(finalizeAggregation(r.m)) = r.h), countIf(toHour(r.t.1) = r.h), countIf(toHour(r.t.2) = 20)
FROM remote('127.0.0.{1,2}', currentDatabase(), t_left) AS l
GLOBAL JOIN (SELECT k, f, a, s, m, h, tuple(f, toDateTime(toUInt32(f))) AS t FROM t_right) AS r ON l.k = r.k
SETTINGS session_timezone = 'America/New_York';

-- `session_timezone` only in a subquery: the shards get it, the query on the initiator does not have it.
SELECT * FROM
(
    SELECT count(), countIf(toHour(r.f) = r.h), countIf(toHour(r.t.2) = r.h)
    FROM remote('127.0.0.{1,2}', currentDatabase(), t_left) AS l
    GLOBAL JOIN (SELECT k, f, h, tuple(f, toDateTime(toUInt32(f))) AS t FROM t_right) AS r ON l.k = r.k
    SETTINGS session_timezone = 'Asia/Tokyo'
);

SELECT * FROM
(
    SELECT count(), countIf(toHour(r.f) = r.h), countIf(toHour(r.t.2) = r.h)
    FROM remote('127.0.0.{1,2}', currentDatabase(), t_left) AS l
    GLOBAL JOIN (SELECT k, f, h, tuple(f, toDateTime(toUInt32(f))) AS t FROM t_right) AS r ON l.k = r.k
    SETTINGS session_timezone = 'America/New_York'
);

DROP TABLE t_left;
DROP TABLE t_right;
