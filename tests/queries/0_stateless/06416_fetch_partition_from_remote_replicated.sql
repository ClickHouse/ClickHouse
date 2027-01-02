-- Tags: zookeeper

-- ALTER TABLE ... ATTACH PARTITION ... FROM remote(...) with replicated tables: the query is not replicated,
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

SYSTEM STOP MERGES fetch_replicated_src;
-- A Keeper retry can skip block number 0, which `ATTACH PART '202611_0_0_0'` below relies on.
INSERT INTO fetch_replicated_src SELECT toDate('2026-11-01') + number % 61, number, toString(number) FROM numbers(1000)
    SETTINGS insert_keeper_fault_injection_probability = 0;
INSERT INTO fetch_replicated_src SELECT toDate('2026-11-01') + number % 61, number + 1000, toString(number) FROM numbers(1000);
INSERT INTO fetch_plain_src SELECT toDate('2026-11-01') + number % 61, number + 5000, toString(number) FROM numbers(500);

SELECT 'from a replicated table to a replicated table';
ALTER TABLE fetch_replica_1 ATTACH PARTITION 202611 FROM remote('127.0.0.1', currentDatabase(), fetch_replicated_src);
SYSTEM SYNC REPLICA fetch_replica_2;
SELECT count(), sum(k) FROM fetch_replica_1;
SELECT count(), sum(k) FROM fetch_replica_2;
SELECT (SELECT count(), sum(k), sum(cityHash64(d, k, s)) FROM fetch_replicated_src WHERE toYYYYMM(d) = 202611)
    = (SELECT count(), sum(k), sum(cityHash64(d, k, s)) FROM fetch_replica_2);

SELECT 'from a plain table to the other replica: the data of both sources is there';
ALTER TABLE fetch_replica_2 ATTACH PARTITION 202611 FROM remote('127.0.0.1', currentDatabase(), fetch_plain_src);
SYSTEM SYNC REPLICA fetch_replica_1;
SELECT count(), sum(k) FROM fetch_replica_1;
SELECT count(), sum(k) FROM fetch_replica_2;

SELECT 'from a replicated table to a plain table';
ALTER TABLE fetch_plain_dst ATTACH PARTITION ALL FROM remote('127.0.0.1', currentDatabase(), fetch_replicated_src);
SELECT (SELECT count(), sum(k), sum(cityHash64(d, k, s)) FROM fetch_replicated_src)
    = (SELECT count(), sum(k), sum(cityHash64(d, k, s)) FROM fetch_plain_dst);

-- Only the replica running `FETCH` gets the detached parts. Attaching them replicates the data.
ALTER TABLE fetch_replica_1 FETCH PARTITION 202612 FROM remote('127.0.0.1', currentDatabase(), fetch_replicated_src);
SYSTEM SYNC REPLICA fetch_replica_2;
SELECT DISTINCT table FROM system.detached_parts WHERE database = currentDatabase() AND table IN ('fetch_replica_1', 'fetch_replica_2');
SELECT count() FROM fetch_replica_1 WHERE toYYYYMM(d) = 202612;
ALTER TABLE fetch_replica_1 ATTACH PARTITION 202612;
SYSTEM SYNC REPLICA fetch_replica_2;
SELECT count() FROM fetch_replica_2 WHERE toYYYYMM(d) = 202612;

-- A replicated source also sends only the requested active part.
TRUNCATE TABLE fetch_plain_dst;
ALTER TABLE fetch_plain_dst ATTACH PART '202611_0_0_0' FROM remote('127.0.0.1', currentDatabase(), fetch_replicated_src);
SELECT count(), max(k) < 1000 FROM fetch_plain_dst;

DROP TABLE fetch_replicated_src;
DROP TABLE fetch_plain_src;
DROP TABLE fetch_replica_1;
DROP TABLE fetch_replica_2;
DROP TABLE fetch_plain_dst;
