-- ALTER TABLE ... ATTACH PARTITION ... FROM remote(...) downloads a partition of a table of another server
-- (here it is the same server, reached through its TCP port) and adds its data to the table.

DROP TABLE IF EXISTS fetch_src;
DROP TABLE IF EXISTS fetch_dst;
DROP TABLE IF EXISTS fetch_other_columns;
DROP TABLE IF EXISTS fetch_other_order;
DROP TABLE IF EXISTS fetch_log;

CREATE TABLE fetch_src (d Date, k UInt64, s String) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY k;
CREATE TABLE fetch_dst (d Date, k UInt64, s String) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY k;

-- Two parts in each of the two partitions.
INSERT INTO fetch_src SELECT toDate('2026-11-01') + number % 61, number, toString(number) FROM numbers(1000);
INSERT INTO fetch_src SELECT toDate('2026-11-01') + number % 61, number + 1000, toString(number) FROM numbers(1000);

SELECT 'a partition';
ALTER TABLE fetch_dst ATTACH PARTITION 202611 FROM remote('127.0.0.1', currentDatabase(), fetch_src);
SELECT count(), min(d), max(d) FROM fetch_dst;
SELECT (SELECT count(), sum(k), sum(cityHash64(d, k, s)) FROM fetch_src WHERE toYYYYMM(d) = 202611)
    = (SELECT count(), sum(k), sum(cityHash64(d, k, s)) FROM fetch_dst);

SELECT 'the data is added to the table, the partition is not replaced';
ALTER TABLE fetch_dst ATTACH PARTITION 202611 FROM remote('127.0.0.1', currentDatabase(), fetch_src);
SELECT count(), min(d), max(d) FROM fetch_dst;

SELECT 'a partition by its ID, the table as database.table';
ALTER TABLE fetch_dst ATTACH PARTITION ID '202612' FROM remote('127.0.0.1', {CLICKHOUSE_DATABASE:Identifier}.fetch_src);
SELECT toYYYYMM(d) AS month, count() FROM fetch_dst GROUP BY month ORDER BY month;

SELECT 'all partitions, with the user and the password';
TRUNCATE TABLE fetch_dst;
ALTER TABLE fetch_dst ATTACH PARTITION ALL FROM remote('127.0.0.1', currentDatabase(), fetch_src, 'default', '');
SELECT (SELECT count(), sum(k), sum(cityHash64(d, k, s)) FROM fetch_src) = (SELECT count(), sum(k), sum(cityHash64(d, k, s)) FROM fetch_dst);

SELECT 'a partition that the other table does not have';
ALTER TABLE fetch_dst ATTACH PARTITION 202501 FROM remote('127.0.0.1', currentDatabase(), fetch_src);
SELECT count() FROM fetch_dst;

SELECT 'the table itself as the source';
ALTER TABLE fetch_dst ATTACH PARTITION 202612 FROM remote('127.0.0.1', currentDatabase(), fetch_dst);
SELECT toYYYYMM(d) AS month, count() FROM fetch_dst GROUP BY month ORDER BY month;

SELECT 'the source has to exist and to be named properly';
ALTER TABLE fetch_dst FETCH PARTITION 202611 FROM remote('127.0.0.1', currentDatabase(), fetch_no_such_table); -- { serverError UNKNOWN_TABLE }
ALTER TABLE fetch_dst FETCH PARTITION 202611 FROM remote('127.0.0.{1,2}', currentDatabase(), fetch_src); -- { serverError BAD_ARGUMENTS }
ALTER TABLE fetch_dst FETCH PARTITION 202611 FROM remote('127.0.0.1|127.0.0.2', currentDatabase(), fetch_src); -- { serverError BAD_ARGUMENTS }
ALTER TABLE fetch_dst FETCH PARTITION 202611 FROM remote('127.0.0.1'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
ALTER TABLE fetch_dst FETCH PARTITION 202611 FROM remote('127.0.0.1', currentDatabase()); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
ALTER TABLE fetch_dst FETCH PARTITION 202611 FROM remote('127.0.0.1', currentDatabase(), fetch_src, 'default', '', k); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
ALTER TABLE fetch_dst FETCH PARTITION 202611 FROM remote(test_shard_localhost, currentDatabase(), fetch_src); -- { serverError BAD_ARGUMENTS }
ALTER TABLE fetch_dst FETCH PARTITION 202611 FROM remote('127.0.0.1', currentDatabase(), fetch_src, 'no_such_user_06415'); -- { serverError AUTHENTICATION_FAILED }
ALTER TABLE fetch_dst FETCH PARTITION 202611 FROM cluster('127.0.0.1', currentDatabase(), fetch_src); -- { clientError SYNTAX_ERROR }
ALTER TABLE fetch_dst FETCH PARTITION 202611 FROM remote; -- { clientError SYNTAX_ERROR }

SELECT 'the tables have to be alike';
CREATE TABLE fetch_other_columns (d Date, k UInt64, s String, x UInt8) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY k;
ALTER TABLE fetch_other_columns FETCH PARTITION 202611 FROM remote('127.0.0.1', currentDatabase(), fetch_src); -- { serverError INCOMPATIBLE_COLUMNS }
SELECT count() FROM fetch_other_columns;

CREATE TABLE fetch_other_order (d Date, k UInt64, s String) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY (k, d);
ALTER TABLE fetch_other_order FETCH PARTITION 202611 FROM remote('127.0.0.1', currentDatabase(), fetch_src); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM fetch_other_order;

-- Also when the partition has no data.
ALTER TABLE fetch_other_columns FETCH PARTITION 202501 FROM remote('127.0.0.1', currentDatabase(), fetch_src); -- { serverError INCOMPATIBLE_COLUMNS }
ALTER TABLE fetch_other_order FETCH PARTITION 202501 FROM remote('127.0.0.1', currentDatabase(), fetch_src); -- { serverError BAD_ARGUMENTS }

CREATE TABLE fetch_log (d Date, k UInt64, s String) ENGINE = Log;
ALTER TABLE fetch_dst FETCH PARTITION ALL FROM remote('127.0.0.1', currentDatabase(), fetch_log); -- { serverError NOT_IMPLEMENTED }
INSERT INTO fetch_log VALUES ('2026-11-01', 1, 'a');
ALTER TABLE fetch_dst ATTACH PART 'all_1_1_0' FROM remote('127.0.0.1', currentDatabase(), fetch_log); -- { serverError CANNOT_BACKUP_TABLE }
ALTER TABLE fetch_dst FETCH PARTITION ALL FROM remote('127.0.0.1', currentDatabase(), fetch_log); -- { serverError NOT_IMPLEMENTED }

SELECT 'the data is the same as before';
SELECT toYYYYMM(d) AS month, count() FROM fetch_dst GROUP BY month ORDER BY month;

SELECT 'formatting';
SELECT formatQuerySingleLine('ALTER TABLE t FETCH PARTITION 202612 FROM remote(\'host:9000\', db.t, \'user\', \'password\')');
SELECT formatQuerySingleLine('alter table t fetch partition id \'202612\' from remoteSecure(\'host\', db, t)');
SELECT formatQuerySingleLine('ALTER TABLE t FETCH PARTITION 202612 FROM \'/clickhouse/tables/t\'');

SELECT formatQuerySingleLine('ALTER TABLE t ATTACH PARTITION 1 FROM remote');
SELECT formatQuerySingleLine('ALTER TABLE t ATTACH PART \'all_1_1_0\' FROM \'path\'');

SELECT 'the query as JSON';
SELECT formatQueryFromJSON(parseQueryToJSON('ALTER TABLE t ATTACH PARTITION ALL FROM remote(\'host\', db.t)'));
SELECT formatQueryFromJSON(parseQueryToJSON('ALTER TABLE t ATTACH PART \'all_2_2_0\' FROM remoteSecure(\'host\', db.t)'));
SELECT formatQueryFromJSON(parseQueryToJSON('ALTER TABLE t FETCH PART \'all_1_1_0\' FROM remote(\'host\', db.t)'));
SELECT formatQueryFromJSON(parseQueryToJSON('ALTER TABLE t FETCH PARTITION 202612 FROM remote(\'host:9000\', db.t, \'user\', \'password\')'));
SELECT formatQueryFromJSON(parseQueryToJSON('ALTER TABLE t FETCH PART \'all_1_1_0\' FROM \'/clickhouse/tables/t\''));
SELECT formatQueryFromJSON(replaceOne(parseQueryToJSON('ALTER TABLE t FETCH PARTITION 1 FROM remote(\'h\', db.t)'), '"name":"remote"', '"name":"mysql"')); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON(replaceOne(parseQueryToJSON('ALTER TABLE t ATTACH PARTITION 1 FROM remote(\'h\', db.t)'), '"from_remote"', '"from":"/zk","from_remote"')); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON(replaceOne(parseQueryToJSON('ALTER TABLE t FETCH PARTITION 1 FROM remote(\'h\', db.t)'), '"part":false', '"part":true')); -- { serverError BAD_ARGUMENTS }

DROP TABLE fetch_src;
DROP TABLE fetch_dst;
DROP TABLE fetch_other_columns;
DROP TABLE fetch_other_order;
DROP TABLE fetch_log;
