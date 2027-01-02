-- Tags: no-fasttest
-- Tag no-fasttest: needs TLS

-- ALTER TABLE ... ATTACH PARTITION ... FROM remoteSecure(...) connects with TLS, to the secure TCP port by default.

DROP TABLE IF EXISTS fetch_secure_src;
DROP TABLE IF EXISTS fetch_secure_dst;

CREATE TABLE fetch_secure_src (d Date, k UInt64, s String) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY k;
CREATE TABLE fetch_secure_dst (d Date, k UInt64, s String) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY k;

INSERT INTO fetch_secure_src SELECT toDate('2026-11-01') + number % 61, number, toString(number) FROM numbers(1000);

ALTER TABLE fetch_secure_dst ATTACH PARTITION 202611 FROM remoteSecure('127.0.0.1', currentDatabase(), fetch_secure_src);
SELECT count(), min(d), max(d) FROM fetch_secure_dst;
SELECT (SELECT count(), sum(k), sum(cityHash64(d, k, s)) FROM fetch_secure_src WHERE toYYYYMM(d) = 202611)
    = (SELECT count(), sum(k), sum(cityHash64(d, k, s)) FROM fetch_secure_dst);

ALTER TABLE fetch_secure_dst FETCH PARTITION ALL FROM remoteSecure('127.0.0.1', currentDatabase(), fetch_secure_src);
SELECT count() FROM fetch_secure_dst;
ALTER TABLE fetch_secure_dst ATTACH PARTITION 202612;
SELECT count() FROM fetch_secure_dst;

DROP TABLE fetch_secure_src;
DROP TABLE fetch_secure_dst;
