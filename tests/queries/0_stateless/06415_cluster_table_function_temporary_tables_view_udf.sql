-- Tags: no-fasttest, zookeeper
-- no-fasttest: needs the test clusters and, for the INSERT, a Replicated table

-- A cluster table function sends the replicas the temporary tables the query reads, also those it reads only through
-- a view (also a parameterized one or one behind an `Alias`), through a SQL UDF, or through an `additional_table_filters`
-- value that needs other parser limits than those of the query.

SET send_logs_level = 'fatal';

INSERT INTO FUNCTION file(currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64')
SELECT number FROM numbers(4) SETTINGS engine_file_truncate_on_insert = 1;

CREATE TEMPORARY TABLE tmp (id UInt64) AS SELECT arrayJoin([2, 3]);

DROP VIEW IF EXISTS v_tmp;
DROP VIEW IF EXISTS v_v_tmp;
CREATE VIEW v_tmp AS SELECT id FROM tmp;
CREATE VIEW v_v_tmp AS SELECT id FROM v_tmp;

SELECT 'view';
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64') WHERE n IN (SELECT id FROM v_tmp);
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64') WHERE n IN (SELECT id FROM v_v_tmp);
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64') WHERE n IN v_tmp;

DROP FUNCTION IF EXISTS udf_06415_has_tmp;
CREATE FUNCTION udf_06415_has_tmp AS x -> x IN (SELECT id FROM tmp);

SELECT 'udf';
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64') WHERE udf_06415_has_tmp(n);
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64') SETTINGS additional_table_filters = {'_table_function.fileCluster': 'udf_06415_has_tmp(n)'};

DROP TABLE IF EXISTS dst SYNC;
CREATE TABLE dst (n UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/06415_dst', 'r1') ORDER BY n;
INSERT INTO dst SELECT n FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64') WHERE udf_06415_has_tmp(n) SETTINGS parallel_distributed_insert_select = 2;
SELECT sum(n), count() FROM dst;
DROP TABLE dst SYNC;

DROP TABLE IF EXISTS dst_dist SYNC;
DROP TABLE IF EXISTS dst_local SYNC;
CREATE TABLE dst_local (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE dst_dist AS dst_local ENGINE = Distributed('test_shard_localhost', currentDatabase(), 'dst_local');
INSERT INTO dst_dist SELECT n FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64') WHERE udf_06415_has_tmp(n) SETTINGS parallel_distributed_insert_select = 2;
SELECT sum(n), count() FROM dst_local;
DROP TABLE dst_dist SYNC;
DROP TABLE dst_local SYNC;

-- The filter of a subquery is parsed with the parser limits of that subquery.
SELECT 'parser limits';
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64')
WHERE n IN (SELECT number FROM numbers(4) SETTINGS max_parser_depth = 1000, additional_table_filters = {'_table_function.numbers': 'number IN (SELECT id FROM tmp) AND ((((((((((((((((((((((((((((((1))))))))))))))))))))))))))))))'})
SETTINGS max_parser_depth = 60;
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64')
WHERE n IN (SELECT number FROM numbers(4) SETTINGS max_parser_depth = DEFAULT, additional_table_filters = {'_table_function.numbers': 'number IN (SELECT id FROM tmp) AND ((((((((((((((((((((((((((((((1))))))))))))))))))))))))))))))'})
SETTINGS max_parser_depth = 60;
SET additional_table_filters = {'_table_function.numbers': 'number IN (SELECT id FROM tmp) AND ((((((((((((((((((((((((((((((1))))))))))))))))))))))))))))))'};
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64')
WHERE n IN (SELECT number FROM numbers(4) SETTINGS max_parser_depth = 1000)
SETTINGS max_parser_depth = 60;
SET additional_table_filters = {};

DROP VIEW IF EXISTS v_param_tmp;
DROP TABLE IF EXISTS alias_v_tmp;
CREATE VIEW v_param_tmp AS SELECT id FROM tmp WHERE id >= {lo:UInt64};
CREATE TABLE alias_v_tmp ENGINE = Alias(currentDatabase(), 'v_tmp');

SELECT 'parameterized view and Alias';
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64') WHERE n IN (SELECT id FROM v_param_tmp(lo = 0));
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64') WHERE n IN (SELECT id FROM v_param_tmp(lo = 3));
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64') WHERE n IN (SELECT id FROM alias_v_tmp);

DROP TABLE alias_v_tmp;
DROP VIEW v_param_tmp;
DROP FUNCTION udf_06415_has_tmp;
DROP VIEW v_v_tmp;
DROP VIEW v_tmp;
