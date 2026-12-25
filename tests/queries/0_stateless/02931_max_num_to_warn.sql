-- Tags: no-parallel, zookeeper, no-flaky-check, no-shared-merge-tree
-- no-shared-merge-tree: `max_replicated_table_num_to_warn` counts `ReplicatedMergeTree` tables only, so the replicated warning is not raised when they are replaced with `SharedMergeTree`.

DROP DATABASE IF EXISTS test_max_num_to_warn_02931;
DROP DATABASE IF EXISTS test_max_num_to_warn_1;
DROP DATABASE IF EXISTS test_max_num_to_warn_2;
DROP DATABASE IF EXISTS test_max_num_to_warn_3;
DROP DATABASE IF EXISTS test_max_num_to_warn_4;
DROP DATABASE IF EXISTS test_max_num_to_warn_5;
DROP DATABASE IF EXISTS test_max_num_to_warn_6;
DROP DATABASE IF EXISTS test_max_num_to_warn_7;
DROP DATABASE IF EXISTS test_max_num_to_warn_8;
DROP DATABASE IF EXISTS test_max_num_to_warn_9;
DROP DATABASE IF EXISTS test_max_num_to_warn_10;
DROP DATABASE IF EXISTS test_max_num_to_warn_11;

DROP NAMED COLLECTION IF EXISTS test_max_num_to_warn_1;
DROP NAMED COLLECTION IF EXISTS test_max_num_to_warn_2;
DROP NAMED COLLECTION IF EXISTS test_max_num_to_warn_3;
DROP NAMED COLLECTION IF EXISTS test_max_num_to_warn_4;
DROP NAMED COLLECTION IF EXISTS test_max_num_to_warn_5;
DROP NAMED COLLECTION IF EXISTS test_max_num_to_warn_6;

CREATE DATABASE IF NOT EXISTS test_max_num_to_warn_02931;
CREATE TABLE IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_1 (id Int32, str String) Engine=MergeTree ORDER BY id;
CREATE TABLE IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_2 (id Int32, str String) Engine=MergeTree ORDER BY id;
CREATE TABLE IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_3 (id Int32, str String) Engine=MergeTree ORDER BY id;
CREATE TABLE IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_4 (id Int32, str String) Engine=MergeTree ORDER BY id;
CREATE TABLE IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_5 (id Int32, str String) Engine=MergeTree ORDER BY id;
CREATE TABLE IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_6 (id Int32, str String) Engine=MergeTree ORDER BY id;
CREATE TABLE IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_7 (id Int32, str String) Engine=MergeTree ORDER BY id;
CREATE TABLE IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_8 (id Int32, str String) Engine=MergeTree ORDER BY id;
CREATE TABLE IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_9 (id Int32, str String) Engine=MergeTree ORDER BY id;
CREATE TABLE IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_10 (id Int32, str String) Engine=MergeTree ORDER BY id;
CREATE TABLE IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_11 (id Int32, str String) Engine=MergeTree ORDER BY id;

CREATE TABLE IF NOT EXISTS test_max_num_to_warn_02931.test_max_replicated_num_to_warn_1 (id Int32, str String) Engine=ReplicatedMergeTree('/clickhouse/test_max_num_to_warn_02931/{database}/{table}', '1') ORDER BY id;
CREATE TABLE IF NOT EXISTS test_max_num_to_warn_02931.test_max_replicated_num_to_warn_2 (id Int32, str String) Engine=ReplicatedMergeTree('/clickhouse/test_max_num_to_warn_02931/{database}/{table}', '1') ORDER BY id;
CREATE TABLE IF NOT EXISTS test_max_num_to_warn_02931.test_max_replicated_num_to_warn_3 (id Int32, str String) Engine=ReplicatedMergeTree('/clickhouse/test_max_num_to_warn_02931/{database}/{table}', '1') ORDER BY id;
CREATE TABLE IF NOT EXISTS test_max_num_to_warn_02931.test_max_replicated_num_to_warn_4 (id Int32, str String) Engine=ReplicatedMergeTree('/clickhouse/test_max_num_to_warn_02931/{database}/{table}', '1') ORDER BY id;
CREATE TABLE IF NOT EXISTS test_max_num_to_warn_02931.test_max_replicated_num_to_warn_5 (id Int32, str String) Engine=ReplicatedMergeTree('/clickhouse/test_max_num_to_warn_02931/{database}/{table}', '1') ORDER BY id;
CREATE TABLE IF NOT EXISTS test_max_num_to_warn_02931.test_max_replicated_num_to_warn_6 (id Int32, str String) Engine=ReplicatedMergeTree('/clickhouse/test_max_num_to_warn_02931/{database}/{table}', '1') ORDER BY id;
CREATE TABLE IF NOT EXISTS test_max_num_to_warn_02931.test_max_replicated_num_to_warn_7 (id Int32, str String) Engine=ReplicatedMergeTree('/clickhouse/test_max_num_to_warn_02931/{database}/{table}', '1') ORDER BY id;
CREATE TABLE IF NOT EXISTS test_max_num_to_warn_02931.test_max_replicated_num_to_warn_8 (id Int32, str String) Engine=ReplicatedMergeTree('/clickhouse/test_max_num_to_warn_02931/{database}/{table}', '1') ORDER BY id;
CREATE TABLE IF NOT EXISTS test_max_num_to_warn_02931.test_max_replicated_num_to_warn_9 (id Int32, str String) Engine=ReplicatedMergeTree('/clickhouse/test_max_num_to_warn_02931/{database}/{table}', '1') ORDER BY id;
CREATE TABLE IF NOT EXISTS test_max_num_to_warn_02931.test_max_replicated_num_to_warn_10 (id Int32, str String) Engine=ReplicatedMergeTree('/clickhouse/test_max_num_to_warn_02931/{database}/{table}', '1') ORDER BY id;
CREATE TABLE IF NOT EXISTS test_max_num_to_warn_02931.test_max_replicated_num_to_warn_11 (id Int32, str String) Engine=ReplicatedMergeTree('/clickhouse/test_max_num_to_warn_02931/{database}/{table}', '1') ORDER BY id;

CREATE VIEW IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_view_1 AS SELECT * FROM test_max_num_to_warn_02931.test_max_num_to_warn_1;
CREATE VIEW IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_view_2 AS SELECT * FROM test_max_num_to_warn_02931.test_max_num_to_warn_2;
CREATE VIEW IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_view_3 AS SELECT * FROM test_max_num_to_warn_02931.test_max_num_to_warn_3;
CREATE VIEW IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_view_4 AS SELECT * FROM test_max_num_to_warn_02931.test_max_num_to_warn_4;
CREATE VIEW IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_view_5 AS SELECT * FROM test_max_num_to_warn_02931.test_max_num_to_warn_5;
CREATE VIEW IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_view_6 AS SELECT * FROM test_max_num_to_warn_02931.test_max_num_to_warn_6;
CREATE VIEW IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_view_7 AS SELECT * FROM test_max_num_to_warn_02931.test_max_num_to_warn_7;
CREATE VIEW IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_view_8 AS SELECT * FROM test_max_num_to_warn_02931.test_max_num_to_warn_8;
CREATE VIEW IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_view_9 AS SELECT * FROM test_max_num_to_warn_02931.test_max_num_to_warn_9;
CREATE VIEW IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_view_10 AS SELECT * FROM test_max_num_to_warn_02931.test_max_num_to_warn_10;
CREATE VIEW IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_view_11 AS SELECT * FROM test_max_num_to_warn_02931.test_max_num_to_warn_11;

CREATE DICTIONARY IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_dict_1 (id Int32, str String) PRIMARY KEY id
SOURCE(CLICKHOUSE(DB 'test_max_num_to_warn_02931' TABLE 'test_max_num_to_warn_1'))LAYOUT(FLAT()) LIFETIME(MIN 0 MAX 1000);
CREATE DICTIONARY IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_dict_2 (id Int32, str String) PRIMARY KEY id
SOURCE(CLICKHOUSE(DB 'test_max_num_to_warn_02931' TABLE 'test_max_num_to_warn_2'))LAYOUT(FLAT()) LIFETIME(MIN 0 MAX 1000);
CREATE DICTIONARY IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_dict_3 (id Int32, str String) PRIMARY KEY id
SOURCE(CLICKHOUSE(DB 'test_max_num_to_warn_02931' TABLE 'test_max_num_to_warn_3'))LAYOUT(FLAT()) LIFETIME(MIN 0 MAX 1000);
CREATE DICTIONARY IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_dict_4 (id Int32, str String) PRIMARY KEY id
SOURCE(CLICKHOUSE(DB 'test_max_num_to_warn_02931' TABLE 'test_max_num_to_warn_4'))LAYOUT(FLAT()) LIFETIME(MIN 0 MAX 1000);
CREATE DICTIONARY IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_dict_5 (id Int32, str String) PRIMARY KEY id
SOURCE(CLICKHOUSE(DB 'test_max_num_to_warn_02931' TABLE 'test_max_num_to_warn_5'))LAYOUT(FLAT()) LIFETIME(MIN 0 MAX 1000);
CREATE DICTIONARY IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_dict_6 (id Int32, str String) PRIMARY KEY id
SOURCE(CLICKHOUSE(DB 'test_max_num_to_warn_02931' TABLE 'test_max_num_to_warn_6'))LAYOUT(FLAT()) LIFETIME(MIN 0 MAX 1000);
CREATE DICTIONARY IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_dict_7 (id Int32, str String) PRIMARY KEY id
SOURCE(CLICKHOUSE(DB 'test_max_num_to_warn_02931' TABLE 'test_max_num_to_warn_7'))LAYOUT(FLAT()) LIFETIME(MIN 0 MAX 1000);
CREATE DICTIONARY IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_dict_8 (id Int32, str String) PRIMARY KEY id
SOURCE(CLICKHOUSE(DB 'test_max_num_to_warn_02931' TABLE 'test_max_num_to_warn_8'))LAYOUT(FLAT()) LIFETIME(MIN 0 MAX 1000);
CREATE DICTIONARY IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_dict_9 (id Int32, str String) PRIMARY KEY id
SOURCE(CLICKHOUSE(DB 'test_max_num_to_warn_02931' TABLE 'test_max_num_to_warn_9'))LAYOUT(FLAT()) LIFETIME(MIN 0 MAX 1000);
CREATE DICTIONARY IF NOT EXISTS test_max_num_to_warn_02931.test_max_num_to_warn_dict_10 (id Int32, str String) PRIMARY KEY id
SOURCE(CLICKHOUSE(DB 'test_max_num_to_warn_02931' TABLE 'test_max_num_to_warn_10'))LAYOUT(FLAT()) LIFETIME(MIN 0 MAX 1000);

CREATE DATABASE IF NOT EXISTS test_max_num_to_warn_1;
CREATE DATABASE IF NOT EXISTS test_max_num_to_warn_2;
CREATE DATABASE IF NOT EXISTS test_max_num_to_warn_3;
CREATE DATABASE IF NOT EXISTS test_max_num_to_warn_4;
CREATE DATABASE IF NOT EXISTS test_max_num_to_warn_5;
CREATE DATABASE IF NOT EXISTS test_max_num_to_warn_6;
CREATE DATABASE IF NOT EXISTS test_max_num_to_warn_7;
CREATE DATABASE IF NOT EXISTS test_max_num_to_warn_8;
CREATE DATABASE IF NOT EXISTS test_max_num_to_warn_9;
CREATE DATABASE IF NOT EXISTS test_max_num_to_warn_10;
CREATE DATABASE IF NOT EXISTS test_max_num_to_warn_11;

CREATE NAMED COLLECTION test_max_num_to_warn_1 AS key = 1;
CREATE NAMED COLLECTION test_max_num_to_warn_2 AS key = 1;
CREATE NAMED COLLECTION test_max_num_to_warn_3 AS key = 1;
CREATE NAMED COLLECTION test_max_num_to_warn_4 AS key = 1;
CREATE NAMED COLLECTION test_max_num_to_warn_5 AS key = 1;
CREATE NAMED COLLECTION test_max_num_to_warn_6 AS key = 1;

INSERT INTO test_max_num_to_warn_02931.test_max_num_to_warn_1 VALUES (1, 'Hello');
INSERT INTO test_max_num_to_warn_02931.test_max_num_to_warn_2 VALUES (1, 'Hello');
INSERT INTO test_max_num_to_warn_02931.test_max_num_to_warn_3 VALUES (1, 'Hello');
INSERT INTO test_max_num_to_warn_02931.test_max_num_to_warn_4 VALUES (1, 'Hello');
INSERT INTO test_max_num_to_warn_02931.test_max_num_to_warn_5 VALUES (1, 'Hello');
INSERT INTO test_max_num_to_warn_02931.test_max_num_to_warn_6 VALUES (1, 'Hello');
INSERT INTO test_max_num_to_warn_02931.test_max_num_to_warn_7 VALUES (1, 'Hello');
INSERT INTO test_max_num_to_warn_02931.test_max_num_to_warn_8 VALUES (1, 'Hello');
INSERT INTO test_max_num_to_warn_02931.test_max_num_to_warn_9 VALUES (1, 'Hello');
INSERT INTO test_max_num_to_warn_02931.test_max_num_to_warn_10 VALUES (1, 'Hello');
INSERT INTO test_max_num_to_warn_02931.test_max_num_to_warn_11 VALUES (1, 'Hello');

SELECT replaceRegexpAll(message, '\(\d+\)', '_'), message_format_string FROM system.warnings WHERE message LIKE 'The number of%' ORDER BY message;

DROP DATABASE IF EXISTS test_max_num_to_warn_02931;
DROP DATABASE IF EXISTS test_max_num_to_warn_1;
DROP DATABASE IF EXISTS test_max_num_to_warn_2;
DROP DATABASE IF EXISTS test_max_num_to_warn_3;
DROP DATABASE IF EXISTS test_max_num_to_warn_4;
DROP DATABASE IF EXISTS test_max_num_to_warn_5;
DROP DATABASE IF EXISTS test_max_num_to_warn_6;
DROP DATABASE IF EXISTS test_max_num_to_warn_7;
DROP DATABASE IF EXISTS test_max_num_to_warn_8;
DROP DATABASE IF EXISTS test_max_num_to_warn_9;
DROP DATABASE IF EXISTS test_max_num_to_warn_10;
DROP DATABASE IF EXISTS test_max_num_to_warn_11;

DROP NAMED COLLECTION IF EXISTS test_max_num_to_warn_1;
DROP NAMED COLLECTION IF EXISTS test_max_num_to_warn_2;
DROP NAMED COLLECTION IF EXISTS test_max_num_to_warn_3;
DROP NAMED COLLECTION IF EXISTS test_max_num_to_warn_4;
DROP NAMED COLLECTION IF EXISTS test_max_num_to_warn_5;
DROP NAMED COLLECTION IF EXISTS test_max_num_to_warn_6;
