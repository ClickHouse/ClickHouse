-- Tags: zookeeper

-- ALTER TABLE ... FETCH PARTITION ... FROM remote(...) with replicated tables: the query is not replicated,
-- but the data it adds to a replica is, and the source can be a replicated table as well.

DROP TABLE IF EXISTS fetch_replicated_src;
DROP TABLE IF EXISTS fetch_plain_src;
DROP TABLE IF EXISTS fetch_replica_1;
DROP TABLE IF EXISTS fetch_replica_2;
DROP TABLE IF EXISTS fetch_plain_dst;

CREATE TABLE fetch_replicated_src (d Date, k UInt64, s String)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/fetch_replicated_src', 'r1') PARTITION BY toYYYYMM(d) ORDER BY k;
CREATE TABLE fetch_plain_src (d Date, k UInt64, s String) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY k;

CREATE TABLE fetch_replica_1 (d Date, k UInt64, s String)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/fetch_replicated_dst', 'r1') PARTITION BY toYYYYMM(d) ORDER BY k;
CREATE TABLE fetch_replica_2 (d Date, k UInt64, s String)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/fetch_replicated_dst', 'r2') PARTITION BY toYYYYMM(d) ORDER BY k;
CREATE TABLE fetch_plain_dst (d Date, k UInt64, s String) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY k;

INSERT INTO fetch_replicated_src SELECT toDate('2026-11-01') + number % 61, number, toString(number) FROM numbers(1000);
INSERT INTO fetch_replicated_src SELECT toDate('2026-11-01') + number % 61, number + 1000, toString(number) FROM numbers(1000);
INSERT INTO fetch_plain_src SELECT toDate('2026-11-01') + number % 61, number + 5000, toString(number) FROM numbers(500);

SELECT 'from a replicated table to a replicated table';
ALTER TABLE fetch_replica_1 FETCH PARTITION 202611 FROM remote('127.0.0.1', currentDatabase(), fetch_replicated_src);
SYSTEM SYNC REPLICA fetch_replica_2;
SELECT count(), sum(k) FROM fetch_replica_1;
SELECT count(), sum(k) FROM fetch_replica_2;
SELECT (SELECT count(), sum(k), sum(cityHash64(d, k, s)) FROM fetch_replicated_src WHERE toYYYYMM(d) = 202611)
    = (SELECT count(), sum(k), sum(cityHash64(d, k, s)) FROM fetch_replica_2);

SELECT 'from a plain table to the other replica: the data of both sources is there';
ALTER TABLE fetch_replica_2 FETCH PARTITION 202611 FROM remote('127.0.0.1', currentDatabase(), fetch_plain_src);
SYSTEM SYNC REPLICA fetch_replica_1;
SELECT count(), sum(k) FROM fetch_replica_1;
SELECT count(), sum(k) FROM fetch_replica_2;

SELECT 'from a replicated table to a plain table';
ALTER TABLE fetch_plain_dst FETCH PARTITION ALL FROM remote('127.0.0.1', currentDatabase(), fetch_replicated_src);
SELECT (SELECT count(), sum(k), sum(cityHash64(d, k, s)) FROM fetch_replicated_src)
    = (SELECT count(), sum(k), sum(cityHash64(d, k, s)) FROM fetch_plain_dst);

DROP TABLE fetch_replicated_src;
DROP TABLE fetch_plain_src;
DROP TABLE fetch_replica_1;
DROP TABLE fetch_replica_2;
DROP TABLE fetch_plain_dst;
