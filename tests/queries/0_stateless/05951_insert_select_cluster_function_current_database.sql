-- Tags: zookeeper, no-fasttest
-- Tag no-fasttest: needs the test clusters and a Replicated table

-- `INSERT ... SELECT ... FROM <cluster table function>` with `parallel_distributed_insert_select` is forwarded to
-- the nodes, which interpret it in their own default database: the names of the `SELECT` that depend on the
-- current database must mean what they mean on the initiator.

DROP TABLE IF EXISTS dst;
DROP TABLE IF EXISTS dist;
DROP TABLE IF EXISTS loc;
DROP DICTIONARY IF EXISTS dct;
DROP TABLE IF EXISTS dsrc;
DROP DICTIONARY IF EXISTS centroids_dict;
DROP TABLE IF EXISTS centroids;
DROP TABLE IF EXISTS allow;

INSERT INTO FUNCTION file(currentDatabase() || '_05951_0.tsv', 'TSV', 'x UInt64') SELECT number + 1 FROM numbers(100) SETTINGS engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_05951_1.tsv', 'TSV', 'x UInt64') SELECT number + 101 FROM numbers(100) SETTINGS engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_05951_2.tsv', 'TSV', 'x UInt64') SELECT number + 201 FROM numbers(100) SETTINGS engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_05951_3.tsv', 'TSV', 'x UInt64') SELECT number + 301 FROM numbers(100) SETTINGS engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_05951_4.tsv', 'TSV', 'x UInt64') SELECT number + 401 FROM numbers(100) SETTINGS engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_05951_5.tsv', 'TSV', 'x UInt64') SELECT number + 501 FROM numbers(100) SETTINGS engine_file_truncate_on_insert = 1;

CREATE TABLE dsrc (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO dsrc SELECT number, number * 10 FROM numbers(1000);
CREATE DICTIONARY dct (k UInt64, v UInt64) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'dsrc')) LAYOUT(FLAT()) LIFETIME(0);

CREATE TABLE centroids (cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY cid;
INSERT INTO centroids VALUES (0, [0., 0.]), (7, [1001., 1001.]);
CREATE DICTIONARY centroids_dict (cid UInt64, vec Array(Float32)) PRIMARY KEY cid SOURCE(CLICKHOUSE(TABLE 'centroids')) LAYOUT(FLAT(MAX_ARRAY_SIZE 1000)) LIFETIME(0);

CREATE TABLE allow (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO allow SELECT number * 2 FROM numbers(300);

CREATE TABLE dst (c String, s String, x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/dst_05951', 'r1') ORDER BY tuple();
CREATE TABLE loc (c String, s String, x UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE dist AS loc ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), loc, rand());

-- Into a Replicated table.
INSERT INTO dst SELECT 'db', currentDatabase() AS d, x
FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_05951_*.tsv', 'TSV', 'x UInt64')
WHERE d = DATABASE() AND d = SCHEMA()
SETTINGS parallel_distributed_insert_select = 2, log_comment = '05951_1';

INSERT INTO dst SELECT 'dict', '', dictGetUInt64('dct', 'v', x)
FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_05951_*.tsv', 'TSV', 'x UInt64')
SETTINGS parallel_distributed_insert_select = 2, log_comment = '05951_2';

INSERT INTO dst SELECT 'schema', current_schema(), x
FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_05951_*.tsv', 'TSV', 'x UInt64')
SETTINGS parallel_distributed_insert_select = 2, log_comment = '05951_2a';

INSERT INTO dst SELECT 'centroid', '', assignCentroid([toFloat32(x), toFloat32(x)], 'centroids_dict')
FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_05951_*.tsv', 'TSV', 'x UInt64')
SETTINGS parallel_distributed_insert_select = 2, log_comment = '05951_2e';

-- A lambda named like the function is called instead of it, in the path too: these queries are not forwarded.
INSERT INTO dst WITH (() -> 'shadow') AS currentDatabase SELECT 'shadow', currentDatabase(), x
FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', {CLICKHOUSE_DATABASE:String} || '_05951_*.tsv', 'TSV', 'x UInt64')
SETTINGS parallel_distributed_insert_select = 2, log_comment = '05951_2b';

INSERT INTO dst WITH (() -> 'shadow') AS f, f AS currentDatabase SELECT 'shadow_ident', currentDatabase(), x
FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', {CLICKHOUSE_DATABASE:String} || '_05951_*.tsv', 'TSV', 'x UInt64')
SETTINGS parallel_distributed_insert_select = 2, log_comment = '05951_2c';

INSERT INTO dst WITH ((v, d) -> length(d)) AS assignCentroid SELECT 'shadow_centroid', '', assignCentroid([toFloat32(x), toFloat32(x)], 'centroids_dict')
FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_05951_*.tsv', 'TSV', 'x UInt64')
SETTINGS parallel_distributed_insert_select = 2, log_comment = '05951_2f';

INSERT INTO dst WITH (currentDatabase -> currentDatabase()) AS call_it SELECT 'shadow_param', call_it(() -> 'shadow'), x
FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_05951_*.tsv', 'TSV', 'x UInt64')
SETTINGS parallel_distributed_insert_select = 2, log_comment = '05951_2g';

INSERT INTO dst WITH ((a, b) -> a + b) AS notIn SELECT 'shadow_in', '', x NOT IN x
FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_05951_*.tsv', 'TSV', 'x UInt64')
SETTINGS parallel_distributed_insert_select = 2, log_comment = '05951_2h';

-- A name that may resolve to a column, an alias or a lambda parameter is not bound: these queries are not forwarded.
INSERT INTO dst SELECT 'in_column', '', allow IN allow
FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_05951_*.tsv', 'TSV', 'allow UInt64')
SETTINGS parallel_distributed_insert_select = 2, log_comment = '05951_2i';

INSERT INTO dst SELECT 'in_lambda', '', indexOf(arrayMap(allow -> x IN allow, [[1], [2]]), 1)
FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_05951_*.tsv', 'TSV', 'x UInt64')
SETTINGS parallel_distributed_insert_select = 2, log_comment = '05951_2j';

INSERT INTO dst SELECT 'centroid_alias', nm, assignCentroid([toFloat32(x), toFloat32(x)], 'centroids_dict' AS nm)
FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_05951_*.tsv', 'TSV', 'x UInt64')
SETTINGS parallel_distributed_insert_select = 2, log_comment = '05951_2k';

INSERT INTO dst SELECT 'centroid_ident', 'centroids_dict' AS d, assignCentroid([toFloat32(x), toFloat32(x)], d)
FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_05951_*.tsv', 'TSV', 'x UInt64')
SETTINGS parallel_distributed_insert_select = 2, log_comment = '05951_2o';

-- A name in the lambda of `APPLY` is bound as anywhere else. An aggregate, as with `APPLY quantileExact(...)`, is not forwarded.
INSERT INTO dst SELECT 'apply', * APPLY (v -> currentDatabase()), x
FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_05951_*.tsv', 'TSV', 'x UInt64')
SETTINGS parallel_distributed_insert_select = 2, log_comment = '05951_2l';

INSERT INTO dst SELECT 'apply_param', '', * APPLY quantileExact(if(currentDatabase() = 'default', 0.9, 0.1))
FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_05951_*.tsv', 'TSV', 'x UInt64')
SETTINGS parallel_distributed_insert_select = 2, log_comment = '05951_2m';

-- An `APPLY` lambda with nothing to bind is forwarded.
INSERT INTO dst SELECT 'apply_plain', currentDatabase(), * APPLY (v -> v + 1)
FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_05951_*.tsv', 'TSV', 'x UInt64')
SETTINGS parallel_distributed_insert_select = 2, log_comment = '05951_2n';

INSERT INTO dst SELECT 'renamed', currentDatabase(), x AS database
FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase() || '_05951_*.tsv', 'TSV', 'x UInt64')
SETTINGS parallel_distributed_insert_select = 2, log_comment = '05951_2d';

-- Into a Distributed table.
INSERT INTO dist SELECT 'db', currentDatabase() AS d, x
FROM fileCluster('test_cluster_two_shards_localhost', currentDatabase() || '_05951_*.tsv', 'TSV', 'x UInt64')
WHERE d = DATABASE() AND d = current_database()
SETTINGS parallel_distributed_insert_select = 2, log_comment = '05951_3';

INSERT INTO dist SELECT 'dict', '', dictGetUInt64('dct', 'v', x)
FROM fileCluster('test_cluster_two_shards_localhost', currentDatabase() || '_05951_*.tsv', 'TSV', 'x UInt64')
SETTINGS parallel_distributed_insert_select = 2, log_comment = '05951_4';

INSERT INTO dist SELECT 'centroid', '', assignCentroid([toFloat32(x), toFloat32(x)], 'centroids_dict')
FROM fileCluster('test_cluster_two_shards_localhost', currentDatabase() || '_05951_*.tsv', 'TSV', 'x UInt64')
SETTINGS parallel_distributed_insert_select = 2, log_comment = '05951_4a';

INSERT INTO dist WITH ((d, a, k) -> length(d)) AS dictGetUInt64 SELECT 'shadow_dict', '', dictGetUInt64('dct', 'v', x)
FROM fileCluster('test_cluster_two_shards_localhost', currentDatabase() || '_05951_*.tsv', 'TSV', 'x UInt64')
SETTINGS parallel_distributed_insert_select = 2, distributed_foreground_insert = 1, log_comment = '05951_4b';

INSERT INTO dist SELECT 'dict_alias', nm, dictGetUInt64('dct' AS nm, 'v', x)
FROM fileCluster('test_cluster_two_shards_localhost', currentDatabase() || '_05951_*.tsv', 'TSV', 'x UInt64')
SETTINGS parallel_distributed_insert_select = 2, distributed_foreground_insert = 1, log_comment = '05951_4c';

INSERT INTO dist SELECT 'dict_ident', 'centroids_dict' AS dct, dictHas(dct, x)
FROM fileCluster('test_cluster_two_shards_localhost', currentDatabase() || '_05951_*.tsv', 'TSV', 'x UInt64')
SETTINGS parallel_distributed_insert_select = 2, distributed_foreground_insert = 1, log_comment = '05951_4d';

INSERT INTO dist WITH 'centroids_dict' AS d SELECT 'centroid_ident', '', assignCentroid([toFloat32(x), toFloat32(x)], d)
FROM fileCluster('test_cluster_two_shards_localhost', currentDatabase() || '_05951_*.tsv', 'TSV', 'x UInt64')
SETTINGS parallel_distributed_insert_select = 2, distributed_foreground_insert = 1, log_comment = '05951_4f';

INSERT INTO dist SELECT 'apply_dict', '', * APPLY (v -> dictGetUInt64('dct', 'v', v))
FROM fileCluster('test_cluster_two_shards_localhost', currentDatabase() || '_05951_*.tsv', 'TSV', 'x UInt64')
SETTINGS parallel_distributed_insert_select = 2, distributed_foreground_insert = 1, log_comment = '05951_4e';

INSERT INTO dist SELECT 'in_subquery', '', x
FROM fileCluster('test_cluster_two_shards_localhost', currentDatabase() || '_05951_*.tsv', 'TSV', 'x UInt64')
WHERE x IN (SELECT x FROM allow)
SETTINGS parallel_distributed_insert_select = 2, log_comment = '05951_5';

INSERT INTO dist SELECT 'in_table', '', x
FROM fileCluster('test_cluster_two_shards_localhost', currentDatabase() || '_05951_*.tsv', 'TSV', 'x UInt64')
WHERE x IN allow
SETTINGS parallel_distributed_insert_select = 2, distributed_foreground_insert = 1, log_comment = '05951_6';

SELECT 'dst';
SELECT c, count(), countIf(s = currentDatabase()), sum(x) FROM dst GROUP BY c ORDER BY c;
SELECT DISTINCT s FROM dst WHERE c IN ('shadow', 'shadow_ident', 'shadow_param');
SELECT DISTINCT s FROM dst WHERE c = 'centroid_alias';
SELECT 'loc';
SELECT c, count(), countIf(s = currentDatabase()), sum(x) FROM loc GROUP BY c ORDER BY c;
SELECT DISTINCT s FROM loc WHERE c = 'dict_alias';

-- The queries that are expected to be forwarded were forwarded: the nodes ran the INSERT SELECT text itself.
SYSTEM FLUSH LOGS query_log;
SELECT 'forwarded';
SELECT log_comment, count() > 0
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND is_initial_query = 0 AND query_kind = 'Insert'
    AND has(databases, currentDatabase()) AND log_comment LIKE '05951\_%'
    AND query LIKE '%fileCluster(%'
GROUP BY log_comment
ORDER BY log_comment;

DROP TABLE dist;
DROP TABLE loc;
DROP TABLE dst;
DROP DICTIONARY dct;
DROP TABLE dsrc;
DROP DICTIONARY centroids_dict;
DROP TABLE centroids;
DROP TABLE allow;
