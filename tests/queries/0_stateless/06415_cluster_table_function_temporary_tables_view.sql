-- Tags: no-fasttest, no-replicated-database
-- no-fasttest: needs the test clusters
-- no-replicated-database: a view over a temporary table cannot be read there, its stored query names `<database>.tmp`

-- A cluster table function sends the replicas the temporary tables the query reads, also those it reads only through
-- a view (also a parameterized one or one behind an `Alias`), through a source that reads other tables (e.g. `merge`),
-- or through an `additional_table_filters` value that needs other parser limits than those of the query.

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

-- The filter of a subquery is parsed with the parser limits of that subquery.
CREATE TEMPORARY TABLE unused (v UInt64) AS SELECT rand64() FROM numbers(200000);
SELECT 'parser limits';
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64')
WHERE n IN (SELECT number FROM numbers(4) SETTINGS max_parser_depth = 50, max_parser_depth = 1000, additional_table_filters = {'_table_function.numbers': 'number IN (SELECT id FROM tmp) AND ((((((((((((((((((((((((((((((1))))))))))))))))))))))))))))))'})
SETTINGS max_parser_depth = 60, log_comment = '06415_parser_limits';
-- The filter parses with these limits, so only the temporary table that it reads is sent.
SYSTEM FLUSH LOGS query_log;
SELECT count() > 0 AND max(ProfileEvents['NetworkSendBytes']) < 500000 FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '06415_parser_limits' AND type = 'QueryFinish' AND is_initial_query;
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64')
WHERE n IN (SELECT number FROM numbers(4) SETTINGS max_parser_depth = DEFAULT, additional_table_filters = {'_table_function.numbers': 'number IN (SELECT id FROM tmp) AND ((((((((((((((((((((((((((((((1))))))))))))))))))))))))))))))'})
SETTINGS max_parser_depth = 60;
SET additional_table_filters = {'_table_function.numbers': 'number IN (SELECT id FROM tmp) AND ((((((((((((((((((((((((((((((1))))))))))))))))))))))))))))))'};
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64')
WHERE n IN (SELECT number FROM numbers(4) SETTINGS max_parser_depth = 1000)
SETTINGS max_parser_depth = 60;
SET additional_table_filters = {};
DROP TEMPORARY TABLE unused;

DROP VIEW IF EXISTS v_param_tmp;
DROP TABLE IF EXISTS alias_v_tmp;
CREATE VIEW v_param_tmp AS SELECT id FROM tmp WHERE id >= {lo:UInt64};
CREATE TABLE alias_v_tmp ENGINE = Alias(currentDatabase(), 'v_tmp');

SELECT 'parameterized view and Alias';
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64') WHERE n IN (SELECT id FROM v_param_tmp(lo = 0));
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64') WHERE n IN (SELECT id FROM v_param_tmp(lo = 3));
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64') WHERE n IN (SELECT id FROM alias_v_tmp);

DROP TABLE IF EXISTS merge_v_tmp;
DROP TABLE IF EXISTS dist_v_tmp;
DROP TABLE IF EXISTS table_as_merge;
DROP VIEW IF EXISTS mv_to_dist;
DROP TABLE IF EXISTS mv_source;
DROP VIEW IF EXISTS v_param_name;
CREATE TABLE merge_v_tmp (id UInt64) ENGINE = Merge(currentDatabase(), '^v_tmp$');
CREATE TABLE dist_v_tmp (id UInt64) ENGINE = Distributed('test_shard_localhost', currentDatabase(), 'v_tmp');
CREATE TABLE table_as_merge (id UInt64) AS merge(currentDatabase(), '^v_tmp$');
CREATE TABLE mv_source (id UInt64) ENGINE = Null;
CREATE MATERIALIZED VIEW mv_to_dist TO dist_v_tmp AS SELECT id FROM mv_source;
CREATE VIEW v_param_name AS SELECT number AS id FROM numbers(4) WHERE number IN {name:Identifier};

-- No identifier of the query names the tables that these sources read.
SELECT 'sources that read other tables';
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64') WHERE n IN (SELECT id FROM merge(currentDatabase(), '^v_tmp$'));
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64') WHERE n IN (SELECT id FROM eval('SELECT id FROM tmp')) SETTINGS enable_eval_table_function = 1;
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64') WHERE n IN (SELECT id FROM remote('127.0.0.1', currentDatabase(), 'v_tmp'));
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64') WHERE n IN (SELECT id FROM v_param_name(name = 'tmp'));
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64') WHERE n IN (SELECT id FROM merge_v_tmp);
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64') WHERE n IN dist_v_tmp;
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64') WHERE n IN (SELECT id FROM table_as_merge);
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64') WHERE n IN (SELECT id FROM mv_to_dist);
SELECT sum(n), count() FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_06415.tsv', 'TSV', 'n UInt64') SETTINGS enable_eval_table_function = 1, additional_table_filters = {'_table_function.fileCluster': 'n IN (SELECT id FROM eval(\'SELECT id FROM tmp\'))'};

DROP VIEW v_param_name;
DROP VIEW mv_to_dist;
DROP TABLE mv_source;
DROP TABLE table_as_merge;
DROP TABLE dist_v_tmp;
DROP TABLE merge_v_tmp;
DROP TABLE alias_v_tmp;
DROP VIEW v_param_tmp;
DROP VIEW v_v_tmp;
DROP VIEW v_tmp;
